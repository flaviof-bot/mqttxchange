# Logs and optional HTTP

## Logging

| Level | Contract |
|---|---|
| error | Human action needed: rejected reload, auth/TLS/policy failures, rejected publish, topic safety cap, unbounded queue ceiling, persistence failure. |
| warn | Coping but degraded: sustained outage, queue shedding, insecure TLS, drain timeout. |
| info | Startup/version/configuration, session lifecycle and subscriptions, reload/shutdown, changed-only periodic summary. |
| debug | One message metadata event per receive or accepted publish, on `mqttxchange::messages`; no payload. |
| trace | The same message event with escaped payload and truncation flag, plus internal pacing/transform decisions. |

`--log-messages` selects `info,mqttxchange::messages=debug`, overriding `RUST_LOG`;
it conflicts with `--log-level`. Ordinary `--log-level` takes precedence over
`RUST_LOG`. Offline commands otherwise default to warn; service mode to info.
`--log-payload-limit N` caps trace content at N source bytes (default 256, zero
hides content). Invalid UTF-8 is replaced for display, and control characters are
escaped, including in message topics. The byte count always describes the full
message. Trace is opt-in: application payloads may contain sensitive user data.

Only application targets are admitted to the CLI sink; raw dependency packet/TLS
dumps are suppressed even with `RUST_LOG=trace`. Configuration credentials are
unprintable, and transport failures use sanitized classifications, not raw errors.
Credential values must not be reused as ordinary topic/host/name/payload fields.

Fields exist only when applicable: broker/session, direction, topic, bytes,
QoS, retain, and `rules` (selected indices; empty for a nonmatch). A configuration
validation event has version and counts, not invented message fields. Summaries
escape embedded newlines, preserving one event per physical line.

Transient connection failure first logs info; continuing failures log warn at most
once per minute per unchanged classification, with `suppressed`. Authentication,
TLS and policy failures use error with the same suppression. Recovery reports the
suppressed count. Queue and router rejection limits remain as documented in
[CONFIGURATION.md](CONFIGURATION.md#pacing-and-queue-events-and-counters). Repeated snapshot failures log once; recovery reports suppressed
repeats. No per-message hot-path event is above debug except rate-limited failures.

## HTTP (service mode only)

Build with `cargo build --locked --features http-metrics`. There is **no listener
by default**, even in that build. Explicitly opt in with, for example,
`--metrics-listen 127.0.0.1:9090`. The flag is unavailable without the feature.
Offline check/probe/status commands do not bind it. A bind failure fails startup.
After a successful bind, listener failure disables only HTTP: forwarding and Unix status continue, with the cause logged at error.
The service integration currently requires Unix.

The responder accepts HTTP/1.1 GET with one Host header and closes after one
response. There is no TLS or authentication: bind loopback or protect the selected
address externally. Never expose these operational names/counters to untrusted
networks. This does not change the local Unix status socket's authorization.

* `/healthz`: 200 `alive` while the event-loop owner answers. A remote broker outage
  does **not** fail liveness. No cached health result can outlive the owner.
* `/readyz`: ready means subscribed and able to forward, not merely connected: every ingress session needs its full QoS 2 SUBACK after connect, reconnect or filter changes; egress-only sessions need only CONNACK.
  Otherwise 503 names each session as `disconnected` or `connected but not subscribed`; retired sessions are excluded, and zero current sessions is ready.
* `/status`: the same JSON view, rows and totals as `status --json`.
* `/metrics`: Prometheus text version 0.0.4, from the exact same Report registry.

Families are `mqttxchange_rule_<field>_total` and
`mqttxchange_session_<field>_total` for cumulative event counters. Queue depths
are gauges without `_total`; timestamps are gauges ending `_milliseconds` (Unix
milliseconds, zero means never). These use all-time counters so SIGUSR2 does not
reset exported counters. Persisted history and removed rows remain included.
`mqttxchange_session_ready` is a 0/1 gauge (the JSON `ready` boolean), cleared on
disconnect or pending subscription changes, preserved across counter resets, and
never inherited from persisted history on restart.

The only labels are `rule="N"` (index in the identity-sorted status table,
including historical rows) and `session="identity"`. **No topic labels** are
exported. Rule table indices can shift on configuration reload: use `/status` to
resolve indices, and do not assume a series index permanently names a rule across
configuration changes. There is no separate HTTP accounting.

Bounds: 4096 request-header bytes, 16 simultaneous clients, one 2-second deadline
for reading, requesting the owner's report and writing; 8 MiB response ceiling.
Bodies and transfer encodings are rejected; unknown paths return 404, mutations
405, malformed requests 400, oversized headers 431. Slow clients and excess
connections are closed. HTTP request contents are never logged. Dropping the
listener aborts its accept task and outstanding clients.
Transient accept failures retry; descriptor exhaustion waits 100 ms between attempts.
Accept warnings log on error-class changes, suppress repeats, and report the suppressed
count on the next change, recovery, or terminal error.

Tests exercise actual TCP responses and an actual service with an unavailable
loopback broker. They also cover readiness transitions, removed sessions,
registry/JSON equality, bounded parsing, timeouts and credential-safe log capture.
