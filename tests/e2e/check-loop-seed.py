#!/usr/bin/env python3
"""Measure the T8b single-seed premise; not a replacement for the full scenario.

Exit 1 when the required increasing queue-drop count is not observed. Both
non-retained and retained variants get a full 60-second observation, with one
injection each. Never adds a flood or duplicate rule to manufacture shedding.
Linux host-binary mode only; all MQTT clients still run in the client container.
"""
import argparse
import json
import os
import re
from pathlib import Path
import socket
import tempfile
import threading
import time

from lib import Stack, command, require


def loop_warnings(text):
    """Only WARN events, never INFO counter snapshots mentioning the field."""
    return [line for line in text.splitlines()
            if re.search(r"\bWARN\b", line) and
            re.search(r"\bsuspected(?:_| )loop\b", line, re.IGNORECASE)]


def resources(pid):
    # /proc stat fields after comm: utime=14, stime=15, rss=24.
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return ((int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK"),
            int(fields[21]) * os.sysconf("SC_PAGE_SIZE"))


def socket_status(stack):
    start = time.monotonic()
    deadline = start + 2
    with socket.socket(socket.AF_UNIX) as sock:
        sock.settimeout(2)
        sock.connect(str(stack.directory / "runtime/status.sock"))
        sock.sendall(b"status\n")
        data = bytearray()
        while True:
            sock.settimeout(max(0.001, deadline - time.monotonic()))
            part = sock.recv(65536)
            if not part:
                break
            data.extend(part)
            require(len(data) <= 8 * 1024 * 1024, "oversized status response")
    json.loads(data)
    return time.monotonic() - start


def observe(stack, retained):
    rules = [{"in": "B1", "out": "B2", "topic": "#"},
             {"in": "B2", "out": "B1", "topic": "#"}]
    policies = {b: {"throttle": "20/1s", "queue": 3} for b in ("B1", "B2")}
    stack.setup(2, rules, policies, extra_args=(
        "--allow-loops", "--status-file", str(stack.directory / "snapshot.json")))
    baseline_cpu, baseline_rss = resources(stack.process.pid)
    start = time.monotonic()
    command(stack.client_command("mosquitto_pub", "B1") +
            ["-V", "mqttv5", "-q", "1", "-t", "loop/seed", "-m", "one-seed"] +
            (["-r"] if retained else []))
    samples = []
    event = threading.Event()
    while True:
        require(stack.process.poll() is None, "bridge exited during loop observation")
        latency = socket_status(stack)
        report = stack.status()
        cpu, rss = resources(stack.process.pid)
        elapsed = time.monotonic() - start
        sessions = [r["since_boot"] for r in report["sessions"]]
        sample = dict(seconds=elapsed, published=[r["published"] for r in sessions],
                      drops=sum(r["dropped_queue_full"] for r in sessions),
                      suspected=sum(r["suspected_loop"] for r in sessions),
                      depth=sum(r["current_queue_depth"] for r in sessions),
                      cpu_seconds=cpu - baseline_cpu, rss_growth=rss - baseline_rss,
                      status_seconds=latency)
        samples.append(sample)
        require(all(r["published"] <= 20 + 20 * (elapsed + 0.03) for r in sessions),
                f"published rate exceeds token-bucket envelope: {sample}")
        require(rss - baseline_rss <= 32 * 1024 * 1024, "RSS growth exceeded 32 MiB")
        # A resource ceiling, not a requirement to complete work quickly: one CPU
        # second per wall second, plus one second for startup/sampling granularity.
        require(cpu - baseline_cpu <= elapsed + 1, "CPU exceeded one core budget")
        if elapsed >= 60:
            break
        # This is the specified observation window, never a readiness condition.
        event.wait(min(0.25, 60 - elapsed))
    final = stack.cli_status()
    (stack.directory / "loop-samples.json").write_text(json.dumps(samples, indent=2))
    (stack.directory / "loop-final.json").write_text(json.dumps(final, indent=2))
    warnings = loop_warnings(stack.log())
    stop = time.monotonic()
    stack.process.terminate()
    # Configured drain is 1s; allow 1s for OS scheduling and process exit.
    code = stack.process.wait(timeout=2)
    require(code == 0, f"SIGTERM exit {code}")
    checkpoints = [next(s for s in samples if s["seconds"] >= t)["drops"]
                   for t in (20, 40, 60)]
    result = dict(retained=retained, injected=1, observation_seconds=samples[-1]["seconds"],
                  published=samples[-1]["published"], drop_checkpoints=checkpoints,
                  suspected=samples[-1]["suspected"], loop_warning_lines=len(warnings),
                  max_depth=max(s["depth"] for s in samples),
                  max_rss_growth=max(s["rss_growth"] for s in samples),
                  cpu_seconds=samples[-1]["cpu_seconds"],
                  max_status_seconds=max(s["status_seconds"] for s in samples),
                  shutdown_seconds=time.monotonic() - stop,
                  drops_climb=0 < checkpoints[0] < checkpoints[1] < checkpoints[2])
    (stack.directory / "seed-summary.json").write_text(json.dumps(result, indent=2))
    print(json.dumps(result), flush=True)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True)
    parser.add_argument("--artifacts", type=Path)
    args = parser.parse_args()
    base = args.artifacts or Path(tempfile.mkdtemp(prefix="mqttx-seed-"))
    results = []
    for retained in (False, True):
        stack = Stack(base / ("retained" if retained else "ordinary"),
                      os.environ.get("CONTAINER_ENGINE", "podman"),
                      str(Path(args.binary).resolve(strict=True)), "",
                      os.environ.get("MQTTX_MOSQUITTO_IMAGE", "docker.io/library/eclipse-mosquitto:2"))
        try:
            results.append(observe(stack, retained))
        finally:
            stack.finish()
    passed = all(r["drops_climb"] for r in results)
    print("single-seed shedding contract: " + ("PASS" if passed else "FAIL"), flush=True)
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
