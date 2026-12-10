"""One mid-stream restart plus three repeats; continuously sampled liveness."""
from lib import chain, require, rule_counts, transcript, wait_for


def run(s):
    s.setup(3, chain(3), {"B2": {"queue": 200}})
    sub = s.subscribe("B3")
    s.monitor()
    initial = s.connects("B2")
    expected = []
    # Quiesce admitted traffic before each stop; publish the next burst while
    # disconnected, proving router-owned queue drain rather than MQTT QoS retry.
    # Exactly-once cannot be promised for an unacknowledged QoS1 packet at kill.
    for cycle in range(4):
        live = f"{cycle}:live"
        s.publish("B1", "test/data", [live])
        expected.append(live)
        sub.count(len(expected))
        s.stop_broker("B2")
        wait_for(f"cycle {cycle}: /readyz=503", lambda: s.http("/readyz")[0] == 503)
        wait_for(f"cycle {cycle}: sampled /readyz=503", lambda: s.samples[-1][2] == 503)
        require(s.http("/healthz")[0] == 200, "broker outage failed liveness")
        queued = [f"{cycle}:queued:{i}" for i in range(5)]
        s.publish("B1", "test/data", queued)
        wait_for(f"cycle {cycle}: five messages held by B2", lambda: s.depth("B2") == 5)
        s.start_broker("B2")
        # Production jitter reaches 60s during flapping; never pretend a 15s
        # harness timeout means recovery is broken. The suite-wide cap still applies.
        wait_for(f"cycle {cycle}: /readyz=200 again", lambda: s.http("/readyz")[0] == 200, 65)
        wait_for(f"cycle {cycle}: sampled /readyz=200", lambda: s.samples[-1][2] == 200)
        expected.extend(queued)
        sub.count(len(expected))
        sub.exact(transcript("test/data", expected))
        require(s.connects("B2") == initial + cycle + 1, "connects did not increment exactly once")
        s.check_monitor()
        print(f"T5 cycle {cycle}: ready 200->503->200, connects={s.connects('B2')}, exact received={len(expected)}", flush=True)
    rule_counts(s, {(f"B{i}", f"B{i+1}", "test/data"): (24, 24, 0) for i in range(1, 3)})
    sub.no_extra(duration=0.5)
    sub.exact(transcript("test/data", expected))
    require(s.depth("B2") == 0, "reconnect backlog not drained")
    require(s.metric("mqttxchange_rule_dropped_queue_full_total") == 0, "outage dropped messages")
    require(all(health == 200 and alive for _, health, _, alive in s.samples), "liveness failed during reconnect")
    print(f"T5: 4 stop/start cycles; 24 exact ordered messages; connects {initial}->{s.connects('B2')}; "
          f"{len(s.samples)} health samples all 200/alive; readiness 503->200 each cycle")
