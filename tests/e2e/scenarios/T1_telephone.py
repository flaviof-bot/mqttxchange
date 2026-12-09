"""Five brokers, four prefixes, byte-exact intermediate and final payloads."""
from lib import chain


def run(s):
    s.setup(5, chain(5, prefix=True))
    middle = s.subscribe("B3")
    last = s.subscribe("B5")
    s.publish("B1", "test/data", ["hello"])
    middle.count(1)
    last.count(1)
    middle.no_extra()
    last.no_extra()
    middle.exact([("test/data", b"2>1>hello")])
    last.exact([("test/data", b"4>3>2>1>hello")])
    print("T1: B3=2>1>hello B5=4>3>2>1>hello; topic=test/data; exact bytes")
