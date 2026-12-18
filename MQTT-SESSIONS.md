# MQTT sessions

Normal invocation now runs the network bridge; `--check`, `--print-plan`, `explain`
and `simulate` remain offline. There is one `rumqttc` client/event loop per planned
session, with its stable client ID. All brokers may be unavailable at startup.

## Wire fidelity and readiness

Sessions use MQTT **5**, clean start and zero session expiry. MQTT 5 is needed for
retain-as-published subscriptions: MQTT 3.1.1 clears RETAIN on live deliveries,
so it cannot meet transparent retain forwarding. There is no silent downgrade to
3.1.1. Brokers must support MQTT 5 (including retain-as-published).

The whole filter union is subscribed at QoS 2 with retain-as-published enabled.
Publish admission stays closed until SUBACK grants QoS 2 for **every** filter.
A denial or lower grant is a recoverable session failure, not permission to drain
with reduced fidelity. Output-only sessions become ready after CONNACK.

Both `Ingress` and `Egress` use the unchanged router contracts. The owner must
poll ingress even for output-only sessions, to service ACKs and reconnect timers.
The poll future owns the event loop across Pending; it is not cancelled and
restarted at each poll. Runtime wakes and token deadlines drive the router.

## Reconnect and bounded state

Every failure drops the entire old event loop, socket, client request channel,
packet IDs and replay state. `EventLoop::clean()` alone is deliberately not used:
it retains replay requests. A new clean session must subscribe before any publish.
Admissions are bounded to 16, including messages still in the request channel;
Pending never accepts or stores the candidate. QoS 1/2 admissions retire on
PUBACK/PUBCOMP, and QoS 0 on the outgoing publish event. The external router queues
remain intact across reconnect; already-admitted but unacknowledged work is
abandoned. This is a freshness-oriented bridge, not durable store-and-forward.

Backoff is independent per session: full uniform jitter in `[0, ceiling]`, ceilings
500, 1000, 2000, 4000, 8000, 16000, 32000, 60000 ms (then capped).
Only a connection lasting at least 30 seconds resets the ceiling. The connection
clock starts at CONNACK. Socket connection attempts have a ten-second timeout.

Logs identify broker, stable session ID, endpoint, TLS and `auth=user:<redacted>`
(or `none`). Raw library errors, MQTT options and credentials are never formatted.
Failures log immediately when classification changes, otherwise at most once per
minute, with the suppressed count. Recovery also reports suppressed failures.
Router connection counters and `connected_since` track CONNACK independently of
subscription readiness. The separate `ready` gauge gates publishing and HTTP
readiness; see [OBSERVABILITY.md](OBSERVABILITY.md#http-service-mode-only).
Received/published counters retain their admission-based meanings.
`bookkeeping()` exposes actual sampled rumqttc inflight/pending gauges and the
transport admission count plus discarded-generation count for lifecycle tests.

TLS uses rustls (see [ARCHITECTURE.md](ARCHITECTURE.md#tls-backend)): system trust by default, with
optional PEM CA and PKCS#8 PEM client identity. Local malformed material is a
startup configuration error naming the `tls.` field; remote TLS and
authentication failures retry. The failure log carries `state=` (`auth-failure`,
`refused`, `tls-failure`, `timeout`, `unreachable`) and, for TLS, `reason=`.
`insecure_skip_verify: true` logs a WARN on every connection (each CONNACK),
not rate-limited, because every such connection is unauthenticated.

`tests/tls_live.rs` proves TLS against a real `eclipse-mosquitto:2` with a CA,
server and client certificates generated at test time (never committed): server
TLS with `ca_file` and a message across the bridge, mutual TLS (and rejection
without the certificate), a wrong CA failing within milliseconds as
`tls-failure reason=certificate-unknown-issuer`, and `insecure_skip_verify`
warning on each of three connects. These tests are opt-in: unless
`MQTTX_REQUIRE_LIVE=1` is set, they print `SKIP` with the reason and do not even
probe podman/docker. `scripts/live-smoke.sh` sets that variable; an unusable
engine is then a failure, never a silent skip.

## Verification

The [local verification reference](CONFIGURATION.md#contributor-verification)
lists what `scripts/ci-local.sh all` actually runs. It includes paused-clock
backoff tests and real rumqttc over loopback fixtures withholding acknowledgements;
the opt-in live-broker cases skip unless explicitly enabled. The reconnect fixture
fills all 16 QoS 1/2 slots before reset and requires a final publication to be ACKed.
This is not the container scenario suite: see the
[E2E harness](tests/e2e/README.md) for that separate entry point.

[LIFECYCLE.md](LIFECYCLE.md) documents implemented signal handling, bounded drain
and reload reconciliation; [STATUS.md](STATUS.md) covers durable counter history.
