# Container end-to-end harness

Linux, Bash, Python 3 (standard library only), and rootless Podman or Docker are
required. No host MQTT clients, compose, credentials, or LAN services are used.
Brokers bind only loopback on dynamically allocated ports. A port-allocation race
fails visibly; the harness never retries a scenario. Host networking is deliberate:
`MQTTX_BIN` runs on the host and reaches exactly the same brokers as image mode.

```sh
# Default: build the http-metrics image, then discover and run every scenario.
tests/e2e/run.sh

# Reuse a compatible host binary. The feature is mandatory, not a skip condition.
cargo build --locked --features http-metrics
MQTTX_BIN="$PWD/target/debug/mqttxchange" tests/e2e/run.sh
MQTTX_BIN="$PWD/target/debug/mqttxchange" tests/e2e/run.sh T3

# Multiple selected scenarios, debugging, or a different engine:
CONTAINER_ENGINE=docker tests/e2e/run.sh T1 T4
MQTTX_BIN="$PWD/target/debug/mqttxchange" tests/e2e/run.sh --keep T2
```

Missing Podman falls back to Docker; missing both is an explicit error. `MQTTX_BIN`
must execute on this host (including its libc). Without it, the Containerfile builds
with `--locked --release --features http-metrics`. `MQTTX_IMAGE` changes the image
tag; `MQTTX_MOSQUITTO_IMAGE` changes the broker/client image (default
`docker.io/library/eclipse-mosquitto:2`). For reproducible CI, pin these inputs to
reviewed image digests. This card does not install a CI job.

The suite has a 285-second watchdog plus bounded teardown, targeting less than
five minutes once images/binary are built. Cold Rust builds and image downloads are
prerequisites and separately bounded, not counted as scenario execution. The final
table reports scenario execution including stack startup/collection/cleanup.
Exceeding the watchdog is a failure, never a skipped PASS. Exit codes are 0 for
success, 1 for scenario/setup/cleanup failure, 2 for shell prerequisites or CLI
usage errors, 124 for the suite deadline, and 130 for SIGINT/SIGTERM interruption.
Deadline expiration still collects logs, tears down the stack and prints the table.

## Evidence and ownership

The printed artifacts directory is retained on success **and** failure. Set
`E2E_ARTIFACTS` to an absolute, fresh, short directory to choose it; Unix socket path
length limits apply. Each scenario has broker configs, subscriber debug/transcript
logs, every broker's logs, app logs, and any failure traceback. T3/T4 save live CLI
status and metrics; T5 saves all `(monotonic_time, health_code, ready_code, alive)`
samples in `health.json`. Startup failures also collect whatever was created.

Normal exit, assertion failure, SIGINT, SIGTERM and watchdog expiration all tear
down owned processes and containers. Cleanup has its own deadlines and errors fail
the run. `--keep` deliberately retains brokers, client container and app (including
on failure); subscribers are closed. Its `keep.json` records engine, exact owned
container names, host app PID (if applicable), and HTTP port. Inspect these, then
terminate that app and remove **only those names** with the recorded engine. No
host checkout, build cache, unrelated container or image is ever removed. SIGKILL
and host crashes cannot be trapped: use the manifest/container prefix to recover.

Subscribers run `mosquitto_sub` in the client container with a PTY so debug SUBACK
lines are flushed. They wait for **received SUBACK** before publishing. Hex payload
format `%x` preserves exact bytes; `%U` timestamps are captured by the MQTT client,
not by the host's pipe reader. `MSG:` is a literal prefix (`@` has special meaning
in Mosquitto formats). The current TSV helper assumes test topics contain no tabs
or newlines; malformed records fail rather than being accepted as missing traffic.
Stack startup also waits for the bridge's own subscription-acknowledgment log
once per subscribing session, after `/readyz`: connected alone does not prove
SUBACK. Output-only sessions and repeated logs from one session cannot satisfy
another ingress session's barrier. Missing acknowledgments fail within 20 seconds.
`python3 tests/e2e/check-startup.py` checks this barrier with test doubles (no brokers).
All waits check a condition with a deadline. Short negative-observation windows
fail upon any extra message; they are not startup/delivery synchronization sleeps.

## Scenarios and explicit interpretations

- **T1:** B1→B2→B3→B4→B5. Exact unchanged topic and byte strings `2>1>hello`
  on B3 and `4>3>2>1>hello` on B5, no extra delivery.
- **T2:** overlapping `sensors/+/temp` and `sensors/#` subscriptions: kitchen
  exactly once on both destinations, deep only on B3. An ordered matching barrier
  follows the negative case. Exact full transcripts reject duplicates, not merely
  excess counter totals. This caught duplicate input deliveries from overlapping
  subscriptions; the product now reduces covered filters. No deduplication is
  added to the harness and no broker option suppresses the symptom.
- **T3:** 50 numbered messages, `5/2s`, queue 200. All arrive in order, zero drops,
  no shedding WARN, matching status/metrics. Every contiguous arrival interval
  obeys the smooth token-bucket envelope, with explicit 30ms timestamp/transport
  tolerance (less than one tenth of a token, not one extra message). Delay counts
  must be positive and agree with metrics.
- **T4:** `1/5s`, queue 3. Send 1..20 back-to-back, then wait for actual delivery of
  `1,18,19,20` and an empty queue before sending 21..23. Full expected transcript is
  `1,18,19,20,21,22,23`, exactly 16 drops, a last-drop timestamp in the overflow
  phase, and rate-limited shedding start/stop WARNs with matching totals.
- **T5:** a three-broker chain, one restart plus three repeats in the **same app
  process**. Each cycle confirms live traffic, stops B2, sees readiness 503, fills
  its disconnected queue with five messages, restarts, sees readiness 200 and
  verifies every drained byte in order and exactly one increment of `connects`.
  Health and process survival are sampled continuously (50ms poll backoff, plus
  bounded HTTP/engine latency). Every sample must be alive/200; sampling cannot
  prove the absence of an arbitrarily short between-sample failure. The stop is
  between acknowledged deliveries, not inside a QoS1 in-flight transaction where
  duplicates are legal. There are no duplicate-count allowances in the drain.

Production reconnect uses full jitter, up to 60s, and only resets after 30s of
stable connection. Each T5 recovery therefore allows 65s, but the aggregate suite
watchdog still applies. Four total cycles exercise recovery against a real broker;
the 50-cycle no-leak proof belongs to the reconnect unit test. A timeout must be
reported, not hidden by rerunning, restarting the app, or changing its backoff.

## C11b checkpoint: status, logs, and counter authority

T12 runs authenticated fan-out traffic with one congested destination. It compares
exact subscriber transcripts to live socket counters and Prometheus metrics,
checks TOTAL against row sums, and verifies snapshot/restart all-time totals. It
then disables HTTP and inspects the application's Linux socket inodes to prove
there are no TCP listeners; checks Unix permissions; rejects unknown/oversized
requests; checks every response for the runtime password; and forwards new traffic
after those requests. The initial opt-in HTTP listener is explicitly accounted for.

T13 runs authenticated traffic at info, debug and trace. Clean shutdown closes
each log before assertions: no per-message events at info, exactly one ingress
and egress event per message at debug/trace, payloads only at trace, and no generated
password in the complete log at any level. Subscription barriers accept both text
and JSON lifecycle logs. Runtime passwords/configs remain in the private artifacts
directory and must never be uploaded or committed.

T1-T5 now check exact matched/forwarded/drop counters before their supplemental
quiet-window checks. `rule_counts` also compares all-time rule totals to metrics.
Subscriber exit errors explicitly report EARLY EXIT, return code, phase, lifetime
bound (480 seconds), and log path rather than disguising expiration as lost traffic.
`python3 tests/e2e/check-audits.py` exercises these regressions using test doubles.

This checkpoint does not implement T6-T11 (including T10b) or best-effort T14.
T8b is separately owned; the diagnostic below remains outside discovery.

## Single-seed loop diagnostic (not full T8b acceptance)

```sh
python3 tests/e2e/check-loop-seed.py --binary "$PWD/target/debug/mqttxchange"
```

This diagnostic runs two fresh two-broker cycles, ordinary and retained, with
`--allow-loops`, `20/1s`, queue 3, and exactly one injection per cycle. Each is
observed for at least 60 seconds. It records session counters, queue depth, CPU,
RSS, Unix status latency, and shutdown time in a private temporary artifacts
directory. It checks the publication upper envelope (20-token burst plus
20/second, 30ms slack), 32 MiB RSS-growth ceiling, one-core CPU budget plus one
CPU-second slack, two-second socket deadline, and successful SIGTERM exit within
the one-second drain plus one second of process-exit/scheduler slack. The latter
latency ceilings are diagnostic operational budgets, not load-independent proofs.

It exits nonzero unless queue drops increase at the 20/40/60-second checkpoints.
A single one-to-one circulation does not itself amplify traffic or guarantee an
overflow: the diagnostic deliberately does not inject additional messages to
force that assertion green. It records `suspected_loop` and warning counts but
does not claim they pass; the router currently labels that counter an
unimplemented extension point. This diagnostic is outside default scenario
discovery; it is evidence for settling the T8b workload contract, not a substitute
for T8b's remaining assertions or the other planned scenarios.

## Extending without changing run.sh

Add `scenarios/T6_description.py` (unique integer ID) exporting `run(stack)`.
Discovery is numeric and automatic. Use `lib.py`'s `Stack`, `wait_for`, `require`,
`chain`, and `transcript`; `lib.sh` owns shell prerequisites. `Stack.setup` takes
broker count, rule dictionaries and per-broker policy overrides; `subscribe`,
`publish`, `status`, `cli_status`, `metric`, and broker stop/start helpers are
available. Raise an exception on failure. The driver owns collection and teardown
in `finally`, so scenarios must not own a second cleanup path. Extend the helper
API for new auth/TLS fixtures rather than exposing credentials in command output.

To exercise harness control paths (including actual image mode):

```sh
python3 tests/e2e/check-harness.py --binary "$PWD/target/debug/mqttxchange" \
  --no-http-binary "$PWD/target/debug/mqttxchange-nohttp"
```

This checks standalone discovery, retained stack, signal/deadline cleanup, fail-closed
feature detection, exact-transcript rejection, failure logs, and default image
mode. The deadline-only regression can also run without starting a broker:
`python3 tests/e2e/check-deadline.py`. One green full-suite run is the worker's
acceptance evidence; independent repeatability runs belong to the operator.
