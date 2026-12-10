"""Five brokers, four prefixes, byte-exact intermediate and final payloads."""
from lib import chain, rule_counts


def run(s):
    s.setup(5, chain(5, prefix=True))
    middle = s.subscribe("B3")
    last = s.subscribe("B5")
    s.publish("B1", "test/data", ["hello"])
    middle.count(1)
    last.count(1)
    rule_counts(s, {(f"B{i}", f"B{i+1}", "test/data"): (1, 1, 0) for i in range(1, 5)})
    middle.no_extra()
    last.no_extra()
    middle.exact([("test/data", b"2>1>hello")])
    last.exact([("test/data", b"4>3>2>1>hello")])
    print("T1: B3=2>1>hello B5=4>3>2>1>hello; topic=test/data; exact bytes")
