# Configuration

## Offline command

```
mqttxchange --brokers examples/brokers.example.yaml --rules examples/rules.example.yaml --check
```

`--check` validates both files without opening network connections, prints
`config OK: N brokers, M rules`, warnings, and positioned field provenance, then
exits 0. Errors go to stderr and exit 1. `--version` reports the package version.
`--log-level error|warn|info|debug|trace|off` controls diagnostics; when omitted,
`RUST_LOG` supplies the filter (default `info`). `--print-plan` prints sessions and
rule bindings and exits offline; it can be combined with `--check`. `--probe` loads
the same files, then connects once to every broker (concurrently, 10 s each) and
prints one line per broker, e.g.
`probe broker=edge endpoint=broker-a.invalid:8883 result=tls-failure reason=certificate-unknown-issuer latency_ms=4`.
`result` is `success`, `auth-failure`, `tls-failure`, `timeout`, `unreachable`
(DNS, refused or reset) or `refused` (any other CONNACK refusal); a summary line
follows. It exits 1 unless every broker accepted the connection and never
prints a credential. It answers "is my password right?", which `--check` cannot. Omitting both
reports that the network runtime is not implemented. A check also prints the
resolved session count as `sessions: N` after its provenance report.

Each path is selected independently: explicit flag, then `MQTTXCHANGE_BROKERS` or
`MQTTXCHANGE_RULES`, then `./brokers.yaml` or `./rules.yaml`, then the corresponding
file in `$XDG_CONFIG_HOME/mqttxchange`, then `/etc/mqttxchange`. Explicit/environment
paths do not silently fall back if unreadable. An unset XDG variable skips that
location. Relative config and indirect/TLS file paths are relative to the process
working directory.

## Schema

Roots are a bare list or a mapping containing only `brokers:` / `rules:` with a
list. Unknown fields, duplicate YAML keys, wrong types and missing required fields
are errors. Explicit null is not an omitted field. No scalar type coercion occurs
for literals; in particular a quoted port is not an integer.

Broker fields:

| Field | Meaning/default |
|---|---|
| `name` | Required unique `[A-Za-z0-9][A-Za-z0-9_.-]{0,63}` reference |
| `host` | Required nonempty DNS name, IPv4 or bare/bracketed IPv6; no URL |
| `port` | Integer 1–65535; defaults to 1883, or 8883 with TLS |
| `username`, `password` | Optional redacted, non-serializable credentials |
| `unique` | Boolean, default false; per-reference session allocation |
| `throttle` | `none` / `unlimited` (default), `N/duration`, `N per duration`, or bare duration (N=1) |
| `queue` | `none` / `unlimited` (default), or a positive integer |
| `tls` | `true` (system roots), or a strict options mapping |

TLS options: `ca_file`, `client_cert`, `client_key` are optional readable regular
file paths; client cert and key must be paired. `insecure_skip_verify` defaults to
false; true warns loudly and conflicts with `ca_file`. `--check` does not parse PEM
or connect; `--probe` does both. Explicit `tls: false` is not supported: omit TLS.

Durations require a positive decimal number (up to nine fractional digits,
representable at nanosecond precision), optional space, and one of these
case-insensitive units:

* `ms`, `msec`, `msecs`, `milli`, `millis`, `millisecond`, `milliseconds`
* `s`, `sec`, `secs`, `second`, `seconds`
* `m`, `min`, `mins`, `minute`, `minutes`
* `h`, `hr`, `hrs`, `hour`, `hours`

Count and queue must be positive integers. Zero, overflow, unknown units and
malformed expressions fail. Unlimited queue means no user limit, not a promise of
unbounded runtime memory. Pacing with keep-newest queues trades delivery for
freshness; the router may shed acknowledged QoS 1/2 messages under congestion.
This is not a store-and-forward broker. A blocked destination can cause shedding
even without a throttle, and unlimited queues still have a safety ceiling.

Rules require string `in`, `out`, `topic`. Optional string `prefix` prepends payload
bytes; `topic_prefix` prepends topic levels (both default empty). A nonempty topic
prefix must end in `/` and contain no wildcard or NUL. Topic filters must be
nonempty UTF-8 without NUL. `+` occupies a whole level; `#` occupies the last whole
level. `?` is literal, never an alias for `+`.

Unknown broker references suggest the nearest existing name. Duplicate
`(in,out,topic,topic_prefix)` rules are errors even if payload prefixes differ.
Immediate self-loops compare normalized host and effective port, not broker names.
Without a topic prefix they are prohibited. Multi-hop cycles are rejected only
when a common topic can continue matching after every hop's topic prefix, including
on repeated circuits. A cycle that returns once but then stops matching is allowed.
An indefinitely growing cycle containing a bare `#` filter has its own
`growing # cycle` diagnostic. Root wildcards never match `$` topics, including in
cycle analysis; `?` remains literal. Empty topic levels are significant.

`--allow-loops` disables every loop check, including immediate self-loops, and
emits `LOOP PROTECTION DISABLED` at WARN. It does not bypass syntax validation.
Use it deliberately: retained loops can create message storms, and prefixed
cycles can grow topics without bound. Analysis stops after 128 endpoint nodes or
100,000 work units (input bytes, edge visits and symbolic work); it emits
`loop check incomplete` and permits startup. Elementary cycles are checked; loops
requiring alternation between distinct cycles can be missed. A successful check
is not a guarantee that the graph is safe. No runtime loop counter exists yet.

## Resolved sessions

`unique: false` creates one session per broker entry, even if unused. All in/out
references share it. `unique: true` creates a separate session for each rule's in
reference and each out reference (including two for an in/out self-reference);
an unused unique broker creates none. Names that alias one endpoint retain
separate sessions. Subscriptions are the sorted union of the input rules' filters;
the transport will subscribe at QoS 2. Each direction has its own throttle/queue.

`--print-plan` shows every session's broker, endpoint, client id, filters,
subscribe/publish rule indices and both-direction policies, plus rule bindings.
Throttle windows render in exact nanoseconds. No credentials or payloads appear.
Sessions sort by stable identity; rule indices retain configuration order.

Client ids start as `mqttxchange-<instance>-<broker>-<nn>`. The instance comes from
`--client-id-prefix`, then `MQTTXCHANGE_INSTANCE`, then the OS hostname. Empty
instances and control characters are errors. Shared sessions use `01`; unique
references use a stable decimal FNV-1a identifier of the rule identity and direction,
not a position-dependent ordinal. Identity includes in/out names, filter and topic
prefix, but not payload prefix. Reordering or inserting unrelated rules does not
change existing client ids. If the raw id exceeds 23 bytes or is non-ASCII, keep
the six-character `mqttxc` stem and append `-` plus a stable 16-hex-digit FNV-1a
hash. Collisions within one plan are rejected. Every client id is logged at INFO.
Two instances with the same instance name can kick each other off indefinitely:
set distinct instance names rather than diagnosing this as network trouble.

## Sources and secrets

Every scalar field in either file supports whole-value `${VARIABLE}` or
`file:/path`. An unset environment variable is fatal. Partial interpolation is
rejected. Resolution is one-pass: a value containing a second reference remains
literal. String fields remain strings; numeric/boolean fields are parsed after
resolution. Resolved errors name the originating variable/file and failed field.

### File contents and permissions

A `file:` target contains the raw UTF-8 value, **not** a YAML document, quoted
string or `KEY=value` assignment. Exactly one trailing LF or CRLF is removed;
no other whitespace is trimmed. An extra newline remains part of the value.
`printf '%s\n'` and editors adding a single final newline are therefore suitable.
Relative targets resolve from the process working directory, not the YAML directory.

| Target | Enforced rules |
|---|---|
| Every `file:` target | Readable regular UTF-8 file; no world-write bit (`0002`). |
| `username` / `password` target | All of the above, **exactly 0600 or 0400**, owned by the effective running UID. Group access, executable bits and special mode bits are rejected. |

Permissions and ownership are checked on the opened descriptor. A private parent
directory does not exempt a 0644 credential file. Non-credential files need not
be 0600 or owned by the running user, but world-writable files always fail.
Systems without Unix permission support fail closed. Failure is fatal during
configuration loading; `--check` exits 1. The diagnostic includes the YAML
file:line:column, field, and `(source: file:<target>)`, identifying the target
without exposing its contents.

Exact diagnostic messages from the resolver (the CLI adds `error:`, position,
field and source):

| Condition | Message |
|---|---|
| Cannot open target | `cannot read file: target` |
| Cannot inspect metadata | `cannot inspect file: target` |
| Not a regular file | `file: target must be a regular file` |
| World-writable (checked before credential mode/owner) | `file: target must not be world-writable` |
| Wrong credential mode or owner | `credential file: requires mode 0600 or 0400 and ownership by the running user` |
| Cannot read contents as UTF-8 | `file: target must contain readable UTF-8` |
| Platform lacks Unix permission checks | `file: permissions cannot be verified on this platform` |

For example, the reproduced 0644 failure is:

```text
error: brokers.yaml:5:15: brokers[0].password: credential file: requires mode 0600 or 0400 and ownership by the running user (source: file:cloud.pw)
```

Use `chmod 600` (or `chmod 400` for read-only delivery) and `chown` to the service's
UID/GID. See the [README's three-command recipe, systemd environment file,
container secret mount and full transcript](README.md#supplying-secrets), and the
[example layout](examples/secrets/README.md). The README is the runnable guide;
this section specifies the checks it relies on.

### Delivery and provenance

* **systemd environment:** `EnvironmentFile=` supplies `${VARIABLE}` values.
  The environment file contains assignments, not raw secret-file contents. For a
  system service, use a root-owned 0600 environment file. Never embed secrets in
  a unit; even a 0600 unit cannot hide properties exposed by the manager. For a
  user service, its manager must be able to read the file. Environment-file
  permissions are deployment precautions, not checks performed by mqttxchange.
* **Container files:** a mounted secret supplies `file:`, not `${VARIABLE}`.
  For Podman, explicitly request `target=cloud.pw,uid=<service-uid>,gid=<service-gid>,mode=0600`
  so `/run/secrets/cloud.pw` is owned by the effective container user. A default
  0444 secret fails. Host and container UIDs can differ under user namespaces;
  the ownership visible to the process inside the container is what matters.

Neither credential values nor raw parser errors appear in logs or check output.
Provenance prints `literal`, `env:VARIABLE`, or `file:/path` at the original YAML
coordinate; source metadata contains supplied fields (defaults are documented
above, not reported as if they appeared in YAML). Only username/password have
credential redaction guarantees; other resolved fields are ordinary configuration.
`scripts/check-secrets.sh` exercises both 0600 success and 0644 failure and asserts
that generated username/password values are absent from both outputs.

Warnings permit startup: incomplete username/password pairs, explicit queues
without pacing, unused unique brokers, names differing only by case, literal
passwords in group/world-readable config files, unusual port/TLS combinations,
and disabled TLS verification. Every diagnostic carries file:line:column.

## Offline dry runs: `explain` and `simulate`

Both subcommands load and validate the same two files as `--check` (same flags,
environment variables and search order), then answer from the router's own plan,
matcher, transforms, token buckets and queues. Neither contacts a broker. Neither
prints a host, port, client id, username, password or TLS path, in either format, at
any log level. `--brokers`, `--rules`, `--allow-loops` and `--log-level` may appear
before or after the subcommand. Exit status is 0, or 1 with one `error:` line for a
configuration, usage or input error. Logging defaults to `warn` here (`--log-level`
or `RUST_LOG` override it), so a normal run prints only the report, on stdout.
`${VAR}` and `file:` values must still resolve, as for `--check`; in CI, set dummy
values.

### `explain`

```
mqttxchange explain --topic TOPIC [--payload TEXT] [--retain] [--qos 0|1|2]
                    [--format text|json] [--max-topic-bytes N]
```

For one hypothetical message, `explain` walks every rule in declaration order, as if the
rule's `in` broker had delivered the message. A matching rule shows:

* the source and destination sessions, with their throttle and queue
* the published topic (`topic_prefix` + topic)
* the payload shape (`prefix` + `<payload>`, with byte counts)
* QoS and retain, which are always preserved
* what happened to `prefix`: applied, none configured, or **SUPPRESSED** because the
  message is a retained delete (retain set, empty payload)

A rule that does not match names the reason. A rewritten topic over the cap is shown as
dropped. The last line is a summary. `--payload` defaults to empty, so `--retain`
alone is a retained delete:

```text
$ mqttxchange explain --topic home/kitchen/temp --retain
explain: topic home/kitchen/temp, payload 0 bytes, qos 0, retain yes (a retained delete)
MATCH    rule[0]  edge -> hub  topic home/+/temp
  session      edge session[1] (shared, throttle unlimited, queue unlimited)  ->  hub session[2] (shared, throttle 2/1s, queue 2)
  out topic    site1/home/kitchen/temp  (topic_prefix "site1/")
  out payload  <empty>  (0 bytes, retained delete)
  qos/retain   qos 0, retain yes (preserved from the inbound message)
  prefix       SUPPRESSED: retained delete (retain set, empty payload); "edge1:" not prepended, payload stays empty
...
3 rules, 2 matches, 2 destinations, prefix suppressed on 1 (retained delete)
```

`session[N]` numbers are the ones `--print-plan` shows. `--max-topic-bytes` sets the
rewritten-topic byte cap (default and maximum 65,535).

### `simulate`

```
mqttxchange simulate --input FILE [--for DURATION] [--format text|json]
                     [--max-topic-bytes N]
```

The input file has one message per line:

```
[@TIME|+DELTA] [from=BROKER] TOPIC [PAYLOAD] [qos=0|1|2] [retain]
```

* `@TIME` is virtual time since the start: `@0`, `@250ms`, `@1.5s` (the throttle
  units). `+DELTA` is relative to the previous line. With neither, the line is at the
  same instant as the previous one (the first line is at `@0`). Time never goes
  backwards.
* `from=BROKER` delivers the message only to that broker's sessions. Without it, the
  message reaches every session whose subscriptions match, as each source broker would
  deliver it.
* `TOPIC` is a concrete topic, with no wildcards.
* `PAYLOAD` is either one token without whitespace, or double-quoted with `\\`, `\"`,
  `\n`, `\r` and `\t` escapes. `""` is an empty payload. Quote a payload that contains
  whitespace, starts with `#`, or reads `retain` or `qos=N`.
* `qos=` defaults to 0. `retain` sets the retain flag; an empty retained payload is a
  retained delete.
* Blank lines and `#` comments are ignored.

Errors name `FILE:LINE` and say what was expected; the line itself is not echoed.

Every session is connected from time zero, and every destination accepts each publish
at once. The report therefore shows the bridge's own decisions: throttle delays, queue
shedding (including the retained-delete case above) and the topic cap. It does not show
broker or network behaviour. Messages at the same instant are all received before the
router is driven. The run covers one hop: forwarded messages are not fed back as input,
so a chain needs one simulation per hop. Without `--for`, the run continues until every
queue drains. With `--for`, it stops at that virtual time. Messages still queued at that
point are reported as *throttled out*; later input is reported as *after window*.

For each destination, in plan order, the report lists:

* **delivered**: virtual time, `#N` (the Nth message in the file), rule, published
  topic, payload, QoS and retain
* **dropped**, with the reason:
  * `queue full at BROKER in|out`: the ingress or egress gate that evicted it
  * `topic too long`
  * `throttled out`

Messages that reached no rule are listed under **not routed** (no matching rule, or
after window), followed by a summary. Counts are per delivery: a message fanned out to
two rules counts once for each. Text times are truncated to milliseconds. JSON gives
microseconds (`at_us`, `end_us`) and the input `line`.

The output is deterministic: the same config and input give byte-identical output in
either format, because time is virtual and every collection is ordered. A user can
therefore test their own config in CI:

```sh
mqttxchange --brokers brokers.yaml --rules rules.yaml simulate --input traffic.txt > expected.txt
# later, in CI:
mqttxchange --brokers brokers.yaml --rules rules.yaml simulate --input traffic.txt | diff -u expected.txt -
```

## Current event inventory

* `info`: `configuration validated; offline check complete`, with broker/rule counts.
* `warn`: `configuration warning; startup permitted`, with a positioned diagnostic.
* Errors: the CLI prints a single `error:` diagnostic and exits 1.

* `info`: `session planned; client id must be unique across instances`, with
  `broker`, `session` (client id), `host` and `port`.
* `warn`: configuration warning diagnostics include `loop check incomplete` and
  `LOOP PROTECTION DISABLED` when applicable.

Structured tracing events include only applicable fields. There are no message
payloads or credential values at any logging level. A check emits lifecycle events
once and terminates. Library routing events and counters are documented below.

## Contributor verification

Run `scripts/ci-local.sh all`: formatting, strict Clippy, locked tests, the executable
secret-documentation proof, then the explicit `e2e: no tests yet` placeholder.
Individual `lint`, `test`, `secrets`, and `e2e`
modes are also available. Every mode ends with a PASS/FAIL line. `Cargo.lock`
pins dependencies and the minimum supported Rust version is 1.88.

`scripts/check-examples.sh` demonstrates the same CLI with the committed examples
and a generated invalid port, asserting exit codes 0 and 1 respectively.
`bash scripts/check-plan.sh` prints the example plan with a fixed instance and
asserts immediate/growing loop rejection and the loud `--allow-loops` bypass.

## Pacing and queue events and counters

The throttle and queue gates (one of each per session direction) do no I/O
themselves; these are the events and counters they provide for the router.

* `warn` `queue full; shedding oldest messages, newest kept; raise queue or relax throttle`:
  a queue started evicting. Fields `broker`, `dir`, `capacity`, `dropped` (drops
  since the previous shedding line), `total_dropped`, `suppressed_episodes`.
* `warn` `queue still full; still shedding oldest messages`: at most once per 60 s
  while an episode lasts, with `dropped` since the previous line.
* `warn` `queue shedding stopped; backlog at or below half capacity`: the episode
  ended (a pop left the queue at or below half capacity), with `depth`.
* An `unlimited` queue uses `error` for the started/still lines
  (`unbounded queue reached its safety ceiling ...`), since its safety ceiling of
  1,000,000 entries was hit, and warns `unbounded queue growing; the destination is
  not keeping up` once per depth threshold (10k, 100k, 250k, 500k) with `depth`,
  `threshold` and `ceiling`.
* Started lines are at least 10 s apart. An episode that starts and ends inside
  that interval is not logged; its drops and the episode count (`suppressed_episodes`)
  are reported by the next line.
* `trace` `token bucket empty; delaying`, with `broker`, `dir`, `wait_ms`.

Counters, read through accessors: limiter `granted` and `throttled_delayed` (calls
that waited for a token); queue `pushed`, `popped`, `dropped_queue_full` and
`depth` (the `current_queue_depth`). All are `u64` and saturate.

## Routing, retained clears and runtime accounting

Payload output is `prefix` bytes followed by input bytes, with no separator.
Topic output is `topic_prefix` followed by the concrete received topic. QoS 0,
1 and 2 and the retain flag are preserved. An **empty retained payload is a
retained DELETE**: the payload stays exactly empty, suppressing `prefix`, while
`topic_prefix` still applies. Empty non-retained payloads get the prefix as usual.

Retained clears have **no shedding exemption**. A flood of other topics can evict
a clear and leave a stale retained value at the destination indefinitely. Increase
`queue` or relax `throttle` when that risk is unacceptable; the queue keeps newest
messages globally per session direction, not the newest value per topic.

The library's `Router::new` optional `topic_limit` argument is a UTF-8 byte cap,
clamped to 65,535. `None` uses that MQTT maximum. Overlong rewrites are dropped,
not published. `explain` and `simulate` expose it as `--max-topic-bytes`; it is not
a YAML field.

Counters live in one registry, `Router::stats()`; `mqttxchange status` (below) renders them:

| Scope | Counters/gauges |
|---|---|
| Rule | `matched` at receive before ingress shedding; `forwarded` on accepted publish; `throttled_delayed` once when an entry first waits at a gate's head (can count once in each direction); `dropped_queue_full` at either gate; `publish_errors` on each failed admission; `dropped_topic_too_long`; `retained_prefix_suppressed` only for a nonempty prefix; optional `last_forwarded_at`, `last_drop_at` in Unix milliseconds |
| Session | `received` including nonmatches; `published` on admission; `connects`, `disconnects` on reported state transitions; optional `connected_since`; `current_queue_depth` = `ingress_queue_depth` + `egress_queue_depth` (not in-flight packets); `dropped_queue_full` per evicted entry; `throttled_delayed` per delayed head; `suspected_loop` reserved at zero |

Ingress drops are charged to every rule matching the evicted message. Egress
drops are charged to the rule that produced the evicted delivery, not the new
arrival. All counts saturate; gauges decrease on drain. `forwarded`/`published`
mean transport acceptance, **not** confirmed delivery or broker acknowledgement.
A disconnect keeps unaccepted queued messages; accepted in-flight packets may be
lost when a clean connection resets. No persistence guarantee is implied.

New event inventory:

* `debug`, target `mqttxchange::messages`: `message received; matching rules selected`
  with broker, session, direction, concrete topic, byte length, QoS, retain and
  matching rule indices (empty means no match); `publish accepted by transport`
  with the same fields and the single producing rule. No payload contents.
* `debug`: `retained delete; payload prefix suppressed`, with destination broker,
  session, rule, direction, rewritten topic and zero payload bytes.
* `error`: `rewritten topic too long; dropped, shorten topic_prefix or remove the
  routing cycle`, with broker, session, rule, direction, resulting topic bytes,
  effective limit and `suppressed`; at most once per rule per 60 seconds.
* `error`: `publish rejected; dropped, check destination policy`, with broker,
  session, rule, direction and `suppressed`; at most once per session per 60 seconds.
* `info`: connected/subscriptions-ready and disconnected/in-flight-cleared state
  transitions with broker/session; emitted only on actual state changes. The
  session owner must apply reconnect backoff, so repeated attempts are not a
  router spin loop.
* `trace`: `router token bucket empty; delaying queued head`, with broker and
  direction, once per delayed entry at each gate. Queue warnings retain the C3
  rate limits above. Router diagnostics never include raw transport error strings.

Error repeat suppression reports skipped lines when that condition next logs.
A terminal suppressed count remains available in the exact action counters;
there is no background summary task in the pure router.

## `status`: what the running service has done

`mqttxchange status` answers "is it working, and how much?" from the running
service, without reading logs. It needs no configuration files.

```
mqttxchange status [--by rule|broker|session] [--totals-only] [--json]
                   [--watch DUR] [--socket PATH] [--file PATH]
```

* One row per rule (`--by rule`, the default): `MATCHED`, `FORWARDED`,
  `THROTTLED` (`throttled_delayed`), `DROPPED` (`dropped_queue_full` plus overlong
  topics and drain-deadline drops) and `ERRORS` (`publish_errors`).
* `--by session` and `--by broker` show the same registry per session or per
  broker: `RECEIVED`, `PUBLISHED`, `THROTTLED`, `DROPPED`, `CONNECTS`,
  `DISCONNECTS` and the `QUEUED` gauge (`current_queue_depth`).
* Every grouping ends with `TOTAL` (since this process started), computed from
  the rows shown, so it always adds up, and `ALL TIME` (the snapshot history
  plus this boot). `--totals-only` prints just those two rows.
* After a `SIGHUP` reload, rows keep their counters when the rule (or session)
  still exists, matched by identity (input, output, topic, topic prefix), not by
  position. Rows added by the reload are marked `(added by reload)`; removed rules
  stay as `(removed by reload)` rows and still count in `TOTAL`, so a changed
  total is explained.
* `--json` prints the full report plus the grouped table and a `source` object.
  `--watch 2s` redraws until interrupted.
* All counters are `u64`, monotonic and saturating. `SIGUSR2` zeroes the live
  ("since boot") counters after folding them into the all-time history.
  `SIGUSR1` logs every row and both totals at `info` (`rule counters`,
  `session counters`, `rule totals`). Every `--stats-interval` (default 300 s)
  the service logs `stats summary since boot` with the rule totals, but only
  if they changed, so an idle bridge stays quiet.

### The status socket

The service listens on a Unix socket only. **There is no TCP listener.**

* Path: `--status-socket`, default `$XDG_RUNTIME_DIR/mqttxchange/status.sock`,
  else `/run/mqttxchange/status.sock`. A missing directory is created `0750`.
  The socket is `0660`, so filesystem permissions decide who may ask.
* The service refuses to start if the socket's directory is world-writable, if
  something other than a socket exists at the path, or if another process is
  listening on it. A stale socket file (nothing listening) is replaced. Abstract
  socket names (`@...`) are refused because they ignore filesystem permissions.
* The protocol is one request line: `status`, `status --by rule|broker|session`
  or `version`. Anything else gets `error: unknown verb; this socket is read-only
  ...` and the connection closes. No verb can change a counter, reload, read a
  file or stop the process.
* Bounds: requests over 256 bytes are refused (up to 128 KiB of the excess is
  discarded so the client can read the error), reads and writes time out after
  2 s, and at most 8 connections are served at once. Answers come from an
  in-memory copy of the report refreshed every second.
* `SO_PEERCRED` is read on every connection and the peer's uid, gid and pid are
  logged at `debug`. `--status-peer-uid U` answers only uid `U` and the service's
  own uid. Refused requests log `warn` `status request refused; the socket only
  answers read verbs` with `reason`, `peer_uid` and `suppressed`, at most once a
  minute.
* Answers contain counters, rule and broker names, session keys, topic filters
  and timestamps only: never a credential, a payload or an endpoint.

### The snapshot file

`--status-file` (default `$XDG_STATE_HOME/mqttxchange/status.json`, else
`/var/lib/mqttxchange/status.json`) holds the same JSON document the socket
serves. The service rewrites it every 60 s and at shutdown, atomically: it writes
a sibling temporary file (`0640`), syncs it, then renames it over the old one.
At startup it becomes the all-time baseline. A truncated or corrupt file is
logged at `warn` (`status snapshot ignored; all-time totals restart from zero`)
and replaced at the next write; it never stops the service. A failed write logs
`warn` `status snapshot not written`, at most once a minute.

When the socket cannot be reached, `status` reads this file instead and says so
on its first line, with the time it was written and its age:

```
FROM SNAPSHOT, NOT LIVE: the service did not answer (...)
numbers are from /var/lib/mqttxchange/status.json written 2026-12-08 21:40:12 UTC (3m 4s ago)
```

`status` exits 1 and names both failures when neither the socket nor the
snapshot is usable.
