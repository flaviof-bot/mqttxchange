#!/usr/bin/env python3
"""Exercise the concrete examples in the reference diagrams using the real CLI."""
import json
from pathlib import Path
import subprocess
import tempfile

binary = Path("target/debug/mqttxchange").resolve()
with tempfile.TemporaryDirectory(prefix="mqttx-reference-") as work:
    root = Path(work)
    brokers, rules, source = (root / n for n in ("brokers.yaml", "rules.yaml", "input.txt"))

    def run(*args):
        command = [str(binary), "--brokers", str(brokers), "--rules", str(rules),
                   "--client-id-prefix", "reference", "--log-level", "off", *args]
        result = subprocess.run(command, text=True, capture_output=True, timeout=30)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout

    brokers.write_text("brokers:\n  - {name: edge, host: broker-a.invalid}\n"
                       "  - {name: hub, host: broker-b.invalid, throttle: 1/1s, queue: 2}\n")
    rules.write_text("rules:\n  - {in: edge, out: hub, topic: 'test/#'}\n")
    source.write_text("@0 from=edge test/data M1\n@100ms from=edge test/data M2\n"
                      "@200ms from=edge test/data M3\n@300ms from=edge test/data M4\n")
    result = json.loads(run("simulate", "--input", str(source), "--format", "json"))
    destination = result["destinations"][0]
    delivered = [(row["payload"], row["at_us"]) for row in destination["delivered"]]
    assert delivered == [("M1", 0), ("M3", 1000000), ("M4", 2000000)], delivered
    assert [(row["id"], row["reason"]) for row in destination["dropped"]] == [(2, "queue_full")]
    print(f"reference behavior: timeline delivered={delivered}; dropped M2 (queue_full)")

    rules.write_text("rules:\n  - {in: edge, out: hub, topic: 'a/#'}\n"
                     "  - {in: edge, out: hub, topic: 'b/#'}\n")
    shared = run("--print-plan")
    assert shared.startswith("plan: 2 sessions, 2 rules\n"), shared
    brokers.write_text(brokers.read_text().replace("name: edge,", "name: edge, unique: true,"))
    unique = run("--print-plan")
    assert unique.startswith("plan: 3 sessions, 2 rules\n"), unique
    print("reference behavior: shared=2 total sessions; edge unique=3 total sessions")

    # Feed each one-hop output into the next invocation: simulate is not recursive.
    brokers.write_text("brokers:\n" + "".join(
        f"  - {{name: B{i}, host: broker-{i}.invalid}}\n" for i in range(1, 6)))
    rules.write_text("rules:\n" + "".join(
        f"  - {{in: B{i}, out: B{i+1}, topic: test/data, prefix: '{i}>'}}\n" for i in range(1, 5)))
    payload = "hello"
    for i in range(1, 5):
        source.write_text(f"@0 from=B{i} test/data {payload}\n")
        result = json.loads(run("simulate", "--input", str(source), "--format", "json"))
        messages = [row for dest in result["destinations"] for row in dest["delivered"]]
        assert len(messages) == 1, messages
        payload = messages[0]["payload"]
        assert messages[0]["topic"] == "test/data"
        assert payload == "".join(f"{n}>" for n in range(i, 0, -1)) + "hello"
        print(f"reference behavior: B{i+1}={payload}; topic=test/data")
print("reference behavior: PASS")
