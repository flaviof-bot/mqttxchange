"""A full 5-token bucket, smooth 2.5/s refill: pacing without shedding."""
from lib import chain, require, rule_counts, single_rule_counts, transcript


def run(s):
    s.setup(2, chain(2), {"B2": {"throttle": "5/2s", "queue": 200}})
    sub = s.subscribe("B2")
    s.publish("B1", "test/data", range(1, 51))
    sub.count(50, timeout=25)
    rule_counts(s, {("B1", "B2", "test/data"): (50, 50, 0)})
    sub.no_extra()
    sub.exact(transcript("test/data", range(1, 51)))
    times = [row[0] for row in sub.rows]
    # Every contiguous interval must obey capacity + smooth refill, not a
    # tumbling-window approximation. 30ms is explicit timestamp/transport slack,
    # less than one tenth of one token; never a whole extra message allowance.
    for left in range(len(times)):
        for right in range(left, len(times)):
            require(right - left + 1 <= 5 + 2.5 * (times[right] - times[left] + 0.030),
                    f"token bucket exceeded at messages {left+1}..{right+1}: {times[right]-times[left]:.6f}s")
    counts = single_rule_counts(s, forwarded=50, drops=0)
    require(counts["throttled_delayed"] > 0, "no throttle delay accounted")
    require(s.metric("mqttxchange_rule_throttled_delayed_total") == counts["throttled_delayed"], "delay metrics disagree")
    require(counts["last_drop_at"] is None, "unexpected last_drop_at")
    require("shedding" not in s.log(), "unexpected shedding WARN for queue=200, messages=50")
    print(f"T3: 50 exact ordered messages; bucket envelope holds ({times[-1]-times[0]:.3f}s); drops=0; no shedding WARN")
