"""Live status/metrics, durable totals, and filesystem-only read-only transport."""
import json
import os
from pathlib import Path
import socket
import stat
import time

from lib import command, require, rule_counts, transcript, wait_for

FIELDS = ("matched", "forwarded", "throttled_delayed", "dropped_queue_full", "publish_errors")


def totals(report):
    for interval, total in (("since_boot", "total_since_boot"), ("all_time", "total_all_time")):
        for field in FIELDS:
            require(report[total][field] == sum(row[interval][field] for row in report["rows"]),
                    f"TOTAL differs from rows: {interval}/{field}")


def request(s, message):
    deadline = time.monotonic() + 5
    with socket.socket(socket.AF_UNIX) as sock:
        sock.settimeout(5)
        sock.connect(str(s.directory / "runtime/status.sock"))
        sock.sendall(message)
        sock.shutdown(socket.SHUT_WR)
        data = bytearray()
        while True:
            sock.settimeout(max(0.001, deadline - time.monotonic()))
            part = sock.recv(65536)
            if not part:
                break
            data.extend(part)
            require(len(data) <= 8 * 1024 * 1024, "status reply exceeded size budget")
    require(s.password.encode() not in data, "generated password leaked in socket response")
    return bytes(data)


def listeners(s):
    """Intersect THIS process's socket fds with Linux IPv4/IPv6 LISTEN inodes.

    Checking the host's entire socket table would count brokers/unrelated jobs.
    Established outbound MQTT connections must not be mistaken for listeners.
    """
    pid = s.process.pid if s.binary else int(s.engine_command(
        "inspect", "--format", "{{.State.Pid}}", s.app_container).stdout)
    root = Path(f"/proc/{pid}")
    inodes = set()
    for fd in (root / "fd").iterdir():
        try:
            target = os.readlink(fd)
        except FileNotFoundError:  # An outbound connection can close during inspection.
            continue
        if target.startswith("socket:["):
            inodes.add(target[8:-1])
    found = []
    for family in ("tcp", "tcp6"):
        for row in (root / "net" / family).read_text().splitlines()[1:]:
            fields = row.split()
            if fields[3] == "0A" and fields[9] in inodes:
                found.append((family, int(fields[1].split(":")[1], 16)))
    return found


def run(s):
    rules = [{"in": "B1", "out": broker, "topic": "test/data"} for broker in ("B2", "B3")]
    policies = {"B2": {"throttle": "1/5s", "queue": 3}}
    s.setup(3, rules, policies, auth=True)
    slow, fast = s.subscribe("B2"), s.subscribe("B3")
    # As in T4, spend the first token on an observed message, not a guessed delay.
    s.publish("B1", "test/data", [1])
    slow.count(1)
    fast.count(1)
    s.publish("B1", "test/data", range(2, 21))
    # Read the live socket while the paced destination still has work to drain.
    def routed():
        report = s.cli_status()
        totals(report)
        require(s.password not in json.dumps(report), "password leaked in live status")
        return sum(r["since_boot"]["matched"] for r in report["rules"]) >= 40
    wait_for("both rules have routed all 20 input messages", routed)
    slow.count(4, timeout=25)
    fast.count(20)
    report = rule_counts(s, {("B1", "B2", "test/data"): (20, 4, 16),
                            ("B1", "B3", "test/data"): (20, 20, 0)})
    slow.no_extra()
    fast.no_extra()
    slow.exact(transcript("test/data", [1, 18, 19, 20]))
    fast.exact(transcript("test/data", range(1, 21)))
    totals(report)
    require(report["total_since_boot"]["forwarded"] == len(slow.rows) + len(fast.rows),
            "forwarded differs from actual subscribers")
    require(report["total_since_boot"]["throttled_delayed"] > 0, "no throttle event observed")
    code, metrics = s.http("/metrics")
    require(code == 200 and s.password not in metrics, "metrics failed or leaked password")
    (s.directory / "before-restart.json").write_text(json.dumps(report, indent=2))
    require(listeners(s) == [("tcp", s.http_port)], "unexpected listener besides opt-in HTTP")
    s.stop_app()  # Clean shutdown must persist the final counters, not an old timer snapshot.
    snapshot = s.cli_status()
    require(snapshot["source"] == "snapshot", "stopped status did not identify snapshot provenance")
    require(snapshot["total_all_time"] == report["total_all_time"], "shutdown snapshot lost totals")

    # Disable the explicitly requested HTTP responder: the status socket itself
    # must not open ANY TCP port. Test the actual process, not a source-code claim.
    index = s.app_args.index("--metrics-listen")
    del s.app_args[index:index + 2]
    s.start_app()
    s.wait_subscriptions(rules, policies)  # Fresh process log is reset at start_app.
    restored = s.cli_status()
    require(restored["source"] == "live", "restart status fell back to snapshot")
    totals(restored)
    require(restored["total_all_time"] == report["total_all_time"], "all-time totals lost on restart")
    require(all(restored["total_since_boot"][field] == 0 for field in FIELDS), "boot counters not reset")
    require(not listeners(s), "socket-only service unexpectedly listens on TCP")
    path = s.directory / "runtime/status.sock"
    require(stat.S_ISSOCK(path.stat().st_mode), "status path is not a socket")
    require(stat.S_IMODE(path.stat().st_mode) == 0o660, "status socket mode is not 0660")
    require(not path.parent.stat().st_mode & 0o002, "status directory is world-writable")
    require(request(s, b"erase-all\n") == b"ERR read-only protocol: unknown verb\n", "garbage verb not rejected")
    require(request(s, b"x" * 200 + b"\n") == b"ERR request too large\n", "oversized request not rejected")
    for verb in (b"status\n", b"status --by rule\n", b"status --by broker\n", b"status --by session\n", b"version\n"):
        require(request(s, verb), "valid read returned empty response")
    require(s.password not in json.dumps(restored), "password leaked in restored status")
    # Positive traffic AFTER hostile requests proves they did not stop forwarding.
    s.publish("B1", "test/data", [21])
    slow.count(5)
    fast.count(21)
    slow.exact(transcript("test/data", [1, 18, 19, 20, 21]))
    fast.exact(transcript("test/data", range(1, 22)))
    final = s.cli_status()
    totals(final)
    require(final["total_since_boot"]["forwarded"] == 2, "hostile requests disturbed forwarding")
    require(final["total_all_time"]["forwarded"] == 26, "restart totals did not accumulate")
    require(s.password not in json.dumps(final), "password leaked after hostile requests")
    print("T12: socket/metrics/subscribers forwarded=24 drops=16; TOTAL sums rows; snapshot/restart retained totals; "
          "0660, safe directory, zero socket-only TCP listeners; garbage/oversize rejected; forwarding survived; no password")
