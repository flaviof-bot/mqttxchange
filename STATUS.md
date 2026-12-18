# Status and counter history

`mqttxchange status` reads local counters without loading brokers/rules or their
credentials. It never contacts a broker. Examples:

```
mqttxchange status
mqttxchange status --by broker --totals-only
mqttxchange status --by session --json
mqttxchange status --watch 2s --status-socket /run/mqttxchange/status.sock
```

Every table shows `since boot / all time` pairs and a TOTAL. Grouping by broker
or session attributes each **rule event to its destination only**; it does not
add source and destination and double-count messages. Removed rules remain in
the rows and TOTAL, marked `removed`; new rules on reload are marked `added`.
JSON contains typed raw rule and session rows, grouped `rows`, and both totals.
`--totals-only` omits individual rows. Timestamps are Unix milliseconds; `null`
means no event/connection. Text labels are escaped, not terminal control codes.

## One owner

The router's `Stats` owns the live counters. Socket reads, periodic summaries,
SIGUSR1, snapshots and [HTTP endpoints](OBSERVABILITY.md#http-service-mode-only) capture `status_report()`
on the same task that performs routing. Historical snapshots are baselines, not
another event counter. SIGHUP reconciles identities, never declaration indices.
A retired session that reappears resumes its earlier counts without duplicate
retired accounting. Payload prefixes and credentials are absent from views.

Rule counts: `matched`, `forwarded`, `throttled_delayed`,
`dropped_queue_full`, `publish_errors`, plus `dropped_drain_timeout`,
`dropped_topic_too_long`, `dropped_packet_too_large`, `retained_prefix_suppressed`. Last forward/drop times
are `last_forwarded_at` and `last_drop_at`. Forwarded means transport admission,
not a broker ACK; errors count failed admission attempts. Delays count once per
queued head per direction. Fan-out can increment multiple rule rows for one
received message.

Session counts: `received`, `published`, `connects`, `disconnects`,
`suspected_loop`, `protocol_errors`, plus gate-level drop/delay/drain counts.
[`suspected_loop`](CONFIGURATION.md#runtime-suspected-loops) counts a recently
published topic arriving on the same session; it is observational, not a drop.
`ready`, `current_queue_depth` (and ingress/egress depths) and `connected_since` are
**gauges**, not monotonic event counters. Depth decreases on drain; readiness and
connection time clear on disconnect, while queued messages remain. Gauges are not
added across restarts. All counts are `u64` and additions
saturate at `u64::MAX`; TOTAL uses the same saturating arithmetic. Timestamps
aggregate by maximum. SIGUSR2 moves the live interval into history before
zeroing live counts, preserving all-time values and current gauges.

## Paths, persistence and bounds

| Flag | Default / meaning |
|---|---|
| `--status-socket PATH` | `$XDG_RUNTIME_DIR/mqttxchange/status.sock`, else `/run/mqttxchange/status.sock` |
| `--status-file PATH` | `status.yaml` beside the socket |
| `--status-group GID` | Optional numeric socket group ID |
| `--status-peer-uid UID` | Optional exact peer UID restriction |
| `--status-peer-group GID` | Optional exact peer primary GID restriction |
| `--status-interval DUR` | `30s`, positive atomic snapshot period |
| `--stats-interval DUR` | `300s`, positive info summary period, only when counters/gauges changed |

Snapshots use an exclusive mode-0600 random temporary file in the same directory,
file sync, atomic rename and directory sync. They are written periodically and
at clean shutdown. Restart loads cumulative values and starts fresh live counts;
crashes can lose events **since the last successful snapshot**, not older totals.
Missing snapshots are normal; corrupt, truncated, oversized, duplicate-identity
or unknown-version snapshots are warned about and ignored (contents never logged).
Snapshots are versioned YAML, limited to 16 MiB. Keep the status file directory
private and writable by the service; disk failures are logged at the interval,
and a failed final save causes a nonzero exit.

If the socket is unreachable, the client reads the snapshot and prints
`SNAPSHOT (socket unreachable; not live)` and its age in seconds. JSON has
`source` and `age_seconds`. No valid socket or snapshot means exit 1.

## Read-only Unix protocol

This protocol has no TCP listener (optional HTTP is separate). Absolute filesystem
paths only; no abstract sockets.
The service creates a missing immediate parent with mode 0750; existing parent
symlinks/non-directories/world-writable directories are refused. A socket is
0660, owned by the service; use the optional numeric group to grant monitoring
access. The filesystem authorizes access; peer credentials (`SO_PEERCRED` on
Linux) are checked and uid/gid logged at debug. Optional restrictions are
additional checks, not replacements for filesystem permissions.

A stale socket is removed only after connect reports connection-refused and a
second inode check matches. Active listeners, ambiguous failures and non-socket
files are never removed. Shutdown removes only this owner's inode.

Exactly one newline-terminated verb per connection:

* `status` — complete credential-free JSON report (also YAML-readable).
* `status --by rule`, `status --by broker`, `status --by session` — text table.
* `version` — package version.

Anything else gets `ERR read-only protocol: unknown verb`. More than 128 bytes
before the newline gets `ERR request too large`. Request, registry wait and
response share a two-second deadline; at most 16 handlers and 16 queued read
requests exist. Response/snapshot input is capped at 16 MiB. Peers beyond the
cap or not matching a UID/GID restriction are closed. No verb resets counters,
reloads configuration, reads arbitrary paths, or writes a file. HTTP endpoints
are [implemented separately](OBSERVABILITY.md#http-service-mode-only), not part of this protocol.
