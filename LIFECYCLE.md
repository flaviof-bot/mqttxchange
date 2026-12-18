# Signals, reload and service lifecycle

The runtime owns an immutable `Arc<Snapshot>`. SIGHUP resolves and validates both
configuration files (including local TLS material) before changing live state.
A rejected reload logs an error and retains the snapshot, transports, queues and
counters. Unreachable brokers are network outages, not configuration failures.

| Change | Reconciliation |
|---|---|
| Connection parameters unchanged | Keep the connected transport and token buckets. Update subscriptions on the same connection when rules change. |
| Only throttle / queue changed | Keep the transport and queued messages. Replace changed limiters; resize queues in place, evicting oldest entries only when shrinking. |
| Endpoint, credentials, TLS settings/material, client ID or `max_packet_bytes` changed | Disconnect and replace the transport. Preserve router-owned pending messages for surviving session identities. |
| Session removed | Drain its egress under its old limiter, up to the deadline; count leftovers and disconnect. |
| Session added | Create an ordinary disconnected session, with independent reconnect/backoff state; no network access during preparation. |

Counters follow rule/session identity, not configuration order. Removed rule rows
and session counters are retained for accounting and marked retired in dumps.
`SIGUSR1` logs every field in that registry. `SIGUSR2` clears live counters but
keeps queue-depth, readiness and connection-time gauges. It first moves the live
interval into history, preserving all-time totals; the next snapshot includes that
history. See [STATUS.md](STATUS.md) for persistence and read-only status APIs.

`SIGTERM` and `SIGINT` stop ingress admission, then drain egress using the existing
limiters. `--drain-timeout` accepts duration syntax such as `5s` (the default) or
`100ms`. Remaining entries are counted in `dropped_drain_timeout` on the session
and attributed rules, and logged at warn level. Already admitted packets receive
a separate bounded 250 ms grace for completion and wire DISCONNECT. A dead peer
cannot block exit; orderly signal shutdown returns exit code 0 unless final status
persistence or another shutdown operation fails. Publishes counted
as forwarded are transport admissions, not a promise of broker acknowledgement.

Linux notification is enabled only with `NOTIFY_SOCKET`. `READY=1` means sessions
were created, not that brokers are reachable. `STATUS=n/m brokers connected`
counts broker entries (all unique sessions of an entry must be ready), once per
second. `WATCHDOG=1` is sent at half `WATCHDOG_USEC` when `WATCHDOG_PID` is absent
or matches this process. Pathname and systemd abstract notification sockets are
supported; socket errors produce one warning then disable notification. Other
platforms compile with notification disabled. The status socket's separate
filesystem-only security policy is unaffected.

Lifecycle info logs report reload, shutdown, connection and counter transitions.
Queue shrink and deadline-drop warnings report exact counts, without payloads or
credentials. TLS setup errors remain sanitized.
