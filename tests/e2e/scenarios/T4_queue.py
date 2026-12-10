"""Keep newest three at 1/5s: predetermined survivors, exact drops and timestamps."""
import time
from lib import chain, require, rule_counts, single_rule_counts, transcript, wait_for

EXPECTED = [1, 18, 19, 20, 21, 22, 23]


def run(s):
    s.setup(2, chain(2), {"B2": {"throttle": "1/5s", "queue": 3}})
    sub = s.subscribe("B2")
    # Spend the first token on purpose. The gate releases its queue head when the event loop
    # next runs, not synchronously on push, so in an uninterrupted 20-message burst *which*
    # message receives that first token is a scheduling outcome: one run produced
    # [3, 18, 19, 20] -- relative order preserved and drops=16 still correct, because 1 and 2
    # had already been evicted by the time the head was released. Publishing 1 alone and
    # observing it makes the straight-through message a fact rather than a race, and proves the
    # two claims separately: one message goes straight through, and the queue keeps the newest
    # three. Do not collapse these back into a single burst.
    s.publish("B1", "test/data", EXPECTED[:1])
    sub.count(1, timeout=20)
    sub.exact(transcript("test/data", EXPECTED[:1]))
    before = int(time.time() * 1000)
    s.publish("B1", "test/data", range(2, 21))
    sub.count(4, timeout=20)
    sub.exact(transcript("test/data", EXPECTED[:4]))
    wait_for("first backlog fully drained", lambda: s.depth("B2") == 0)
    after = int(time.time() * 1000)
    s.publish("B1", "test/data", range(21, 24))
    sub.count(7, timeout=20)
    rule_counts(s, {("B1", "B2", "test/data"): (23, 7, 16)})
    sub.no_extra()
    sub.exact(transcript("test/data", EXPECTED))
    counts = single_rule_counts(s, forwarded=len(EXPECTED), drops=16)
    require(counts["matched"] == 23, "not all 23 messages accounted")
    require(before <= counts["last_drop_at"] <= after, f"last_drop_at outside overflow phase: {counts}")
    warnings = [line for line in s.log().splitlines() if "shedding" in line]
    require(len(warnings) == 2 and all("WARN" in line for line in warnings), f"expected bounded start/stop WARNs: {warnings}")
    require("queue full; shedding oldest" in warnings[0] and "shedding stopped" in warnings[1], "missing shedding start/stop")
    require("total_dropped=16" in warnings[1], "WARN total disagrees with status/transcript")
    print("T4: exact transcript=1,18,19,20,21,22,23; status/metrics drops=16; last_drop_at in overflow phase; two shedding WARNs")
