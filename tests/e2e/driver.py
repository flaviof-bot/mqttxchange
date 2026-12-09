#!/usr/bin/env python3
"""Discovery, summary, bounded suite lifetime and unconditional ownership cleanup."""
import argparse
import importlib.util
import os
from pathlib import Path
import signal
import sys
import tempfile
import time
import traceback

from lib import Stack, command, require


def interrupted(signum, _frame):
    raise KeyboardInterrupt(f"signal {signum}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scenario", nargs="*", help="IDs such as T3 (default: all)")
    parser.add_argument("--keep", action="store_true", help="retain stack, even on failure")
    args = parser.parse_args()
    files = sorted(Path(__file__).with_name("scenarios").glob("T[0-9]*.py"),
                   key=lambda p: (int(p.stem.split('_')[0][1:]), p.name))
    known = {p.stem.split('_')[0]: p for p in files}
    require(len(known) == len(files), "duplicate scenario IDs")
    require(not set(args.scenario) - known.keys(), "unknown scenario ID")
    selected = [p for key, p in known.items() if not args.scenario or key in args.scenario]
    require(selected, "no scenarios discovered")
    engine = os.environ["CONTAINER_ENGINE"]
    binary = os.environ.get("MQTTX_BIN")
    image = os.environ.get("MQTTX_IMAGE", "localhost/mqttxchange-e2e:local")
    if binary:
        binary = str(Path(binary).resolve(strict=True))
        help_text = command([binary, "--help"]).stdout
    else:
        root = Path(__file__).resolve().parents[2]
        command([engine, "build", "-f", str(root / "tests/e2e/Containerfile"),
                 "-t", image, str(root)], timeout=600, visible=True)
        help_text = command([engine, "run", "--rm", image, "--help"]).stdout
    require("--metrics-listen" in help_text,
            "binary lacks http-metrics; build with cargo build --locked --features http-metrics")
    # Pull before starting the suite deadline. No MQTT client is installed on the host.
    broker_image = os.environ.get("MQTTX_MOSQUITTO_IMAGE", "docker.io/library/eclipse-mosquitto:2")

    if command([engine, "image", "inspect", broker_image], check=False).returncode:
        command([engine, "pull", broker_image], timeout=180, visible=True)
    base = Path(os.environ.get("E2E_ARTIFACTS", tempfile.mkdtemp(prefix="mqttx-e2e-"))).resolve()
    base.mkdir(parents=True, exist_ok=True)
    print(f"artifacts: {base}", flush=True)
    results = []
    started = time.monotonic()
    signal.signal(signal.SIGTERM, interrupted)
    signal.signal(signal.SIGINT, interrupted)
    signal.signal(signal.SIGALRM, interrupted)
    signal.alarm(285)
    try:
        for path in selected:
            name = path.stem.split('_')[0]
            stack = Stack(base / name, engine, binary, image, broker_image, args.keep)
            begin = time.monotonic()
            result = "FAIL"
            try:
                spec = importlib.util.spec_from_file_location(name, path)
                assert spec is not None and spec.loader is not None
                module = importlib.util.module_from_spec(spec)
                spec.loader.exec_module(module)
                module.run(stack)
                stack.check_monitor()
                result = "PASS"
            except Exception as error:
                print(f"{name}: FAIL: {error}", flush=True)
                (stack.directory / "failure.txt").write_text(traceback.format_exc())
            finally:
                # An interrupt during cleanup must not strand the remaining stack.
                # Every cleanup operation already has its own short deadline.
                signal.alarm(0)
                signal.signal(signal.SIGINT, signal.SIG_IGN)
                signal.signal(signal.SIGTERM, signal.SIG_IGN)
                try:
                    stack.finish()
                except Exception as error:
                    result = "FAIL"
                    print(f"{name}: cleanup/collection FAIL: {error}", flush=True)
                results.append((name, result, time.monotonic() - begin))
                signal.signal(signal.SIGINT, interrupted)
                signal.signal(signal.SIGTERM, interrupted)
                signal.alarm(max(1, int(285 - (time.monotonic() - started))))
    except KeyboardInterrupt as error:
        print(f"e2e interrupted/deadline: {error}", flush=True)
        return 130
    finally:
        signal.alarm(0)
        print("\nSCENARIO  RESULT  SECONDS")
        for name, result, elapsed in results:
            print(f"{name:8}  {result:6}  {elapsed:.2f}")
        print(f"suite seconds: {time.monotonic() - started:.2f}", flush=True)
    return int(any(result != "PASS" for _, result, _ in results))


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print(f"e2e: {exc}", file=sys.stderr)
        sys.exit(1)
