"""Fan-out, one-level and multi-level matching, including a negative delivery."""
from lib import require, rule_counts


def run(s):
    s.setup(3, [{"in": "B1", "out": "B2", "topic": "sensors/+/temp"},
                {"in": "B1", "out": "B3", "topic": "sensors/#"}])
    narrow = s.subscribe("B2")
    broad = s.subscribe("B3")
    s.publish("B1", "sensors/kitchen/temp", ["temperature"])
    s.publish("B1", "sensors/a/b/c", ["deep"])
    # Ordered matching barrier follows the negative case on the same broker.
    s.publish("B1", "sensors/barrier/temp", ["barrier"])
    narrow.count(2)
    broad.count(3)
    rule_counts(s, {("B1", "B2", "sensors/+/temp"): (2, 2, 0),
                    ("B1", "B3", "sensors/#"): (3, 3, 0)})

    narrow.no_extra()
    broad.no_extra()
    narrow.exact([("sensors/kitchen/temp", b"temperature"), ("sensors/barrier/temp", b"barrier")])
    broad.exact([("sensors/kitchen/temp", b"temperature"), ("sensors/a/b/c", b"deep"),
                 ("sensors/barrier/temp", b"barrier")])
    require(s.metric("mqttxchange_rule_forwarded_total") == 5, "fan-out count differs from subscribers")
    print("T2: kitchen reaches both once; deep only B3; ordered barrier and exact transcripts")
