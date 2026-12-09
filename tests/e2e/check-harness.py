#!/usr/bin/env python3
"""Exercise real harness control paths; run only on an isolated Linux build host."""
import argparse
import json
import os
from pathlib import Path
import signal
import shutil
import subprocess
import tempfile

from lib import command, require, wait_for


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True)
    parser.add_argument("--no-http-binary", required=True)
    args = parser.parse_args()
    engine = os.environ.get("CONTAINER_ENGINE", "podman")
    run = str(Path(__file__).with_name("run.sh").resolve())
    root = Path(tempfile.mkdtemp(prefix="mqttx-controls-"))
    base_env = dict(os.environ, MQTTX_BIN=str(Path(args.binary).resolve()))

    def containers():
        return set(command([engine, "ps", "-a", "--filter", "name=mqttx-e2e-", "--format", "{{.Names}}"]).stdout.splitlines())

    before = containers()
    env = dict(base_env, MQTTX_BIN=str(Path(args.no_http_binary).resolve()))
    result = command([run, "T1"], env=env, check=False)
    require(result.returncode != 0 and "binary lacks http-metrics" in result.stderr, "missing-feature binary was not rejected")
    require(containers() == before, "feature rejection created containers")
    print("control: missing http-metrics rejected before stack startup", flush=True)

    result = command([run, "T999"], env=base_env, check=False)
    require(result.returncode != 0 and "unknown scenario" in result.stderr, "unknown scenario was accepted")
    print("control: unknown scenario rejected", flush=True)

    env = dict(base_env, E2E_ARTIFACTS=str(root / "keep"))
    result = command([run, "--keep", "T1"], env=env, timeout=90, visible=True)
    manifests = list((root / "keep").glob("*/keep.json"))
    require(len(manifests) == 1 and manifests[0].parent.name == "T1", "standalone discovery did not select only T1")
    kept = json.loads(manifests[0].read_text())
    try:
        for name in kept["containers"]:
            require(command([engine, "inspect", "--format", "{{.State.Running}}", name]).stdout.strip() == "true",
                    f"--keep lost container {name}")
        os.kill(kept["pid"], 0)
        print("control: standalone T1 PASS; --keep retained every broker/client and host app", flush=True)
    finally:
        os.kill(kept["pid"], signal.SIGTERM)
        for name in reversed(kept["containers"]):
            command([engine, "rm", "-f", name], timeout=10)
    require(containers() == before, "kept-stack cleanup leaked containers")

    for sig in (signal.SIGINT, signal.SIGTERM):
        directory = root / sig.name
        env = dict(base_env, E2E_ARTIFACTS=str(directory))
        with (root / f"{sig.name}.log").open("w") as log:
            child = subprocess.Popen([run, "T3"], env=env, stdout=log, stderr=subprocess.STDOUT,
                                     stdin=subprocess.DEVNULL)
            try:
                def started():
                    require(child.poll() is None, "harness exited before interrupt test")
                    path = directory / "T3/B2.log"
                    return path.exists() and "MSG:" in path.read_text()
                wait_for(f"{sig.name}: real throttled delivery before interrupt", started, 30)
                child.send_signal(sig)
                require(child.wait(timeout=30) != 0, "interrupted harness returned success")
            finally:
                if child.poll() is None:
                    child.terminate()
                    child.wait(timeout=30)
        require(containers() == before, f"{sig.name} leaked containers")
        require(len(list(directory.glob("T3/*-b*.log"))) == 2, "interrupt lost broker logs")
        require((directory / "T3/mqttxchange.log").exists(), "interrupt lost application log")
        print(f"control: {sig.name} after real traffic exits nonzero, collects logs, removes all owned containers", flush=True)

    # A temporary extension proves discovery and intentionally demands the wrong
    # bytes after real traffic. This is a harness negative control, not a product
    # result and not a modification to any checked-in scenario.
    fixture = root / "fixture"
    (fixture / "scenarios").mkdir(parents=True)
    for filename in ("run.sh", "lib.sh", "driver.py", "lib.py"):
        shutil.copy2(Path(run).with_name(filename), fixture / filename)
    (fixture / "scenarios/T999_negative.py").write_text(
        'from lib import chain\n'
        'def run(s):\n'
        '    s.setup(2, chain(2))\n'
        '    sub = s.subscribe("B2")\n'
        '    s.publish("B1", "test/data", ["actual"])\n'
        '    sub.count(1)\n'
        '    sub.exact([("test/data", b"deliberately-wrong")])\n')
    directory = root / "failure"
    result = command([str(fixture / "run.sh"), "T999"], env=dict(base_env, E2E_ARTIFACTS=str(directory)), timeout=90, check=False, visible=True)
    require(result.returncode != 0 and "exact transcript" in result.stdout, "wrong byte expectation was not rejected")
    require(len(list(directory.glob("T999/*-b*.log"))) == 2, "failure lost broker logs")
    require((directory / "T999/mqttxchange.log").exists(), "failure lost app log")
    require(containers() == before, "failed scenario leaked containers")
    print("control: discovered negative fixture rejects wrong bytes; nonzero exit and all broker/app logs", flush=True)

    env = dict(base_env, E2E_ARTIFACTS=str(root / "image"))
    del env["MQTTX_BIN"]
    command([run, "T1"], env=env, timeout=720, visible=True)
    require(containers() == before, "image mode leaked containers")
    print("control: default http-metrics image build and standalone T1 PASS; teardown complete", flush=True)
    print(f"control artifacts: {root}", flush=True)


if __name__ == "__main__":
    main()
