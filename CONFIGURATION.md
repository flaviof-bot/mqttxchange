# Configuration

See [OBSERVABILITY.md](OBSERVABILITY.md) for log levels, `--log-messages`,
payload limits and the optional HTTP health/readiness/status/metrics endpoints.

## Broker requirements

Every broker, source and destination, must speak **MQTT 5**. A broker that only
offers MQTT 3.1.1 will not work, and the reason is specific rather than a
preference: forwarding a *retained* message needs the **Retain As Published**
subscription option, which exists only in MQTT 5. Under 3.1.1 a broker clears the
retain flag on delivery to a subscriber, so a bridge cannot tell a retained
message from a live one and has nothing to republish as retained — exactly the
behaviour a dashboard or a home-automation system depends on. The receive-size
ceiling is likewise advertised with the MQTT 5 `Maximum Packet Size` property.

Mosquitto has supported MQTT 5 since 1.6; most current brokers do.

## Local status (no broker access)

See [STATUS.md](STATUS.md) for the read-only Unix protocol, persistence, counter
semantics, security bounds and examples. `mqttxchange status` requires no YAML
configuration or credentials. HTTP endpoints are not provided by this command.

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
(DNS, refused or reset), `packet-too-large`, `protocol-error`, or `refused`
(any other CONNACK refusal); a summary line
follows. It exits 1 unless every broker accepted the connection and never
prints a credential. It answers "is my password right?", which `--check` cannot. Omitting both
starts the network runtime. A check also prints the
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
| `max_packet_bytes` | Maximum incoming MQTT packet bytes, including headers; integer 1–268435460, default **1048576 (1 MiB)** |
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

`--allow-loops` disables parse-time loop checks, including immediate self-loops, and
emits `LOOP PROTECTION DISABLED` at WARN. It does not bypass syntax validation.
Use it deliberately: retained loops can create message storms, and prefixed
cycles can grow topics without bound. Analysis stops after 128 endpoint nodes or
100,000 work units (input bytes, edge visits and symbolic work); it emits
`loop check incomplete` and permits startup. Elementary cycles are checked; loops
requiring alternation between distinct cycles can be missed. A successful check
is not a guarantee that the graph is safe. Runtime observation remains enabled,
including with `--allow-loops`; it is not a substitute for the parse-time check.

### Runtime suspected loops

The session counter `suspected_loop` increments for each ingress arrival whose
exact topic that **same session** accepted for publish less than **10 seconds**
ago. The published topic is the rewritten output, not the rule's input topic.
Pending, rejected and merely queued publishes are not evidence. Admission is not
a broker acknowledgement, so this is deliberately **a warning, not an error**.
A legitimate mirror configuration or an independent publisher using the same
topic can raise it. No message is dropped, blocked, changed or deduplicated by
the detector; QoS, retain, pacing and routing are unchanged.

The short monotonic-clock window catches quick round trips while avoiding stale
correlations. Receives never refresh it; successful publish admissions do.
Per session, history is capped at **1,024 distinct topics** (`TOPIC_CAP`) and
**1 MiB of topic bytes** (`BYTE_CAP`), plus bounded indexing metadata. These
limits cover ordinary working sets without allowing high-cardinality or long-topic
traffic to grow memory indefinitely. The least recently published topic is
forgotten first (equal timestamps sort by topic). Expiry is checked on ingress
and accepted publishes, so an idle session may retain its bounded allocation.
Eviction and expiry intentionally permit false negatives. Different sessions,
including `unique: true` in/out references, do not share history; changing-topic
cycles may also go undetected.

`warn` **`suspected loop`** logs `broker`, `session`, `dir=in`, the escaped
concrete `topic` and `suppressed`, never the payload. It logs once per remembered
topic, not once per arrival. Re-publishing refreshes the window without resetting
that warning state. Repeated detections still increment the counter and are
accumulated in a saturating per-session `suppressed` count, reported and cleared
when another topic next warns. A topic forgotten by expiry/eviction can warn
again. There is no periodic summary task; if nothing next warns, the exact
detections remain in `suspected_loop`.

`status --json` exposes the counter in session `since_boot` and `all_time` rows;
`/metrics` exposes `mqttxchange_session_suspected_loop_total` with a session label,
not a topic label. SIGHUP preserves counters, recent history and warning state
by session identity, including when plan indices change. Normal counter reset
and persistence semantics apply (see [STATUS.md](STATUS.md)); recent-topic
history is not persisted across process restarts.

### Packet and topic limits

Set `max_packet_bytes: 2097152` on a broker to accept packets up to 2 MiB.
Whole-value `${MQTTX_PACKET_BYTES}` and `file:/path/to/limit.txt` work just like
other numeric fields. Each session advertises its broker entry's limit in the
MQTT 5 CONNECT Maximum Packet Size property; the same value sets its receive
parser ceiling. Changing this field on reload reconnects the affected sessions
to renegotiate the limit; unchanged sessions are retained.

**A message larger than our configured maximum is dropped by the broker,
silently. mqttxchange cannot see or count it.** MQTT 5 explicitly requires the
broker to behave as if it completed that delivery. Set the limit generously,
allowing for topic bytes, packet identifiers, properties and packet headers as
well as payloads; queue depth multiplies the potential memory cost.

A broker may impose its own smaller limit on packets we send. We check its
CONNACK Maximum Packet Size before admitting each rewritten publish, counting
local refusals in rule `dropped_packet_too_large` (also `publish_errors`). The
packet is dropped, an ERROR with `reason=packet-too-large` is rate-limited to
once per session per 60 seconds with a suppressed count, and the session stays
connected. Payload bytes are never included in that diagnostic.

`--max-topic-bytes N` now applies to **runtime, explain and simulate**; the
default and hard maximum remain 65535 bytes. It caps the rewritten topic, not
the payload or the whole packet, and survives reload. Topics exceeding the cap
are refused by the router, counted in rule `dropped_topic_too_long`, and logged
at ERROR with the existing per-rule rate limit; neither session reconnects.
The 1 MiB transport default lets long legal inbound topics reach this guard.

A peer violating the advertised receive ceiling is different: it causes a
`packet-too-large` connection failure and reconnect with backoff. Malformed
or out-of-order MQTT and protocol-error DISCONNECTs are `protocol-error`, never
`unreachable`. Both increment session `protocol_errors`; these are not silent
broker-side drops. The new counters appear in status since-boot/all-time rows
and the corresponding rule/session `_total` HTTP metrics. Old saved status
files default the new counters to zero.

## Resolved sessions

`unique: false` creates one session per broker entry, even if unused. All in/out
references share it. `unique: true` creates a separate session for each rule's in
reference and each out reference (including two for an in/out self-reference);
an unused unique broker creates none. Names that alias one endpoint retain
separate sessions. Overlapping input filters are collapsed for subscription when
one covers another; each rule still fires independently, even to the same destination.
`--print-plan` shows this reduced set at QoS 2, not one subscription per rule.
Overlaps where neither filter covers the other (such as `a/+` and `+/b`) remain;
brokers delivering per matching subscription can still duplicate those arrivals.
Each direction has its own throttle/queue.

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
UID/GID. The recipes below show creation, delivery and the full check transcript;
see also the [example layout](examples/secrets/README.md).

### Create a secret file

Every scalar field in either YAML file accepts these three forms:

| Form | Example | Meaning |
|---|---|---|
| Literal | `host: broker-a.invalid` | Use the value as written; avoid literal credentials. |
| Environment | `password: ${MQTTX_HUB_PW}` | Look up the whole value; an unset variable is fatal. |
| File | `password: file:/run/secrets/cloud.pw` | Read the value from a local UTF-8 file. |

With `/run/secrets` already created and writable by the account that will run
mqttxchange, and `MQTTX_CLOUD_PW` set in your shell, these **three commands** create
the file above. In Bash, `read -r -s -p 'Cloud password: ' MQTTX_CLOUD_PW` lets you
enter it without putting it in shell history; do not enable shell tracing.

```sh
install -m 600 /dev/null /run/secrets/cloud.pw
(umask 077; printf '%s\n' "${MQTTX_CLOUD_PW:?set MQTTX_CLOUD_PW first}" > /run/secrets/cloud.pw)
chmod 600 /run/secrets/cloud.pw && chown "$(id -u):$(id -g)" /run/secrets/cloud.pw
```

For the deliberately non-secret example `MQTTX_CLOUD_PW=example-not-a-real-password`,
the whole file and its bytes are:

```text
$ cat /run/secrets/cloud.pw
example-not-a-real-password
$ od -An -tx1 /run/secrets/cloud.pw
 65 78 61 6d 70 6c 65 2d 6e 6f 74 2d 61 2d 72 65
 61 6c 2d 70 61 73 73 77 6f 72 64 0a
```

The final `0a` is the trailing newline. A file with **no trailing newline** is
equally valid; only one is stripped. Do not display a real secret this way.

- `"example-not-a-real-password"` is wrong: the quotes become part of the secret.
- `password=example-not-a-real-password` or YAML `password: example-not-a-real-password`
  is wrong: the assignment or wrapper becomes part of the secret, not metadata.

These commands replace an existing file's contents. If provisioning as an
administrator for a different service account, use that account's UID/GID in
`chown`, not the administrator's. `/run` is volatile: provision again after reboot.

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

#### systemd: environment delivery

For `password: ${MQTTX_HUB_PW}`, a system service can read an environment file:

```ini
[Service]
User=mqttxchange
EnvironmentFile=/etc/mqttxchange/mqttxchange.env
```

This example assumes an existing `mqttxchange` service account; use the actual
service user (`mqttxchange` for the [packaged unit](DEPLOY.md)) in your deployment.

That file uses **`MQTTX_HUB_PW=...` assignments**, unlike a raw `.pw` file. Populate
it privately using systemd's environment-file quoting rules; protect it with
`chmod 600` and `chown root:root` (the system manager reads it before switching
users). Do not paste credentials into the unit. A unit that contains credentials
would also need mode **0600**, but that is not sufficient protection: unit
properties/environment can be exposed through systemd's management interfaces.
Prefer `file:` delivery when that exposure is unacceptable. For a user service,
the environment file must instead be owned/readable by that user's manager.

#### Containers: mounted-file delivery

With a locally built image named `localhost/mqttxchange:local` whose entrypoint is
`mqttxchange`, and your real config files in the current directory:

```sh
podman secret create cloud ./cloud.pw
podman run --rm --user 0:0 \
  --secret cloud,target=cloud.pw,uid=0,gid=0,mode=0600 \
  -v "$PWD/brokers.yaml:/config/brokers.yaml:ro,Z" \
  -v "$PWD/rules.yaml:/config/rules.yaml:ro,Z" \
  localhost/mqttxchange:local --brokers /config/brokers.yaml --rules /config/rules.yaml --check
```

The secret lands at **`/run/secrets/cloud.pw`**, matching the `file:` example above. Set both
`--user` and the secret's `uid`/`gid` to the image's service UID/GID when running
non-root. Set `mode=0600` explicitly: a default 0444 mount fails the credential
check. This file mount does **not** supply `${MQTTX_HUB_PW}`; supply that variable
separately, or change that broker to its own `file:` secret. The image is a local
build prerequisite, not an already-published release.

#### Offline proof: values stay private

This minimal input demonstrates all three source labels. `file:cloud.pw` is relative
to the **process working directory**, not the YAML file's directory:

```yaml
brokers:
  - name: cloud
    host: broker-a.invalid
    username: ${MQTTX_HUB_USER}
    password: file:cloud.pw
```

With `rules.yaml` containing `rules: []`, `MQTTX_HUB_USER` set and `cloud.pw`
created with the three commands above (substitute `cloud.pw` for the absolute
path), the transcript is:

```text
$ mqttxchange --brokers brokers.yaml --rules rules.yaml --check --log-level off
config OK: 1 brokers, 0 rules
brokers.yaml:2:3: brokers: literal
brokers.yaml:2:9: brokers[0]: literal
brokers.yaml:3:11: brokers[0].host: literal
brokers.yaml:2:11: brokers[0].name: literal
brokers.yaml:5:15: brokers[0].password: file:cloud.pw
brokers.yaml:4:15: brokers[0].username: env:MQTTX_HUB_USER
rules.yaml:1:8: rules: literal
sessions: 1
exit=0
$ chmod 644 cloud.pw
$ mqttxchange --brokers brokers.yaml --rules rules.yaml --check --log-level off
error: brokers.yaml:5:15: brokers[0].password: credential file: requires mode 0600 or 0400 and ownership by the running user (source: file:cloud.pw)
exit=1
```

`exit=` records the shell exit status. No username or password value appears;
`--log-level off` only removes lifecycle logs, not validation errors or provenance.
Restore `chmod 600 cloud.pw` and ownership by the running user to fix this error.
[`scripts/check-secrets.sh`](scripts/check-secrets.sh) generates disposable values,
asserts both statuses and checks that neither credential appears in the output.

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

* `info`: `configuration validated`, with version and broker/rule/session counts.
* `warn`: `configuration warning; startup permitted`, with a positioned diagnostic.
* Errors: the CLI prints a single `error:` diagnostic and exits 1.

* `info`: `session planned; client id must be unique across instances`, with
  `broker`, `session` (client id), `host` and `port`.
* `warn`: configuration warning diagnostics include `loop check incomplete` and
  `LOOP PROTECTION DISABLED` when applicable.

Structured tracing events include only applicable fields. Credentials are never
logged; payloads appear only at explicit trace level. A check emits lifecycle events
once and terminates. Library routing events and counters are documented below.

## Contributor verification

Run `scripts/ci-local.sh all` for formatting, strict Clippy, locked Rust tests,
the executable secret-documentation proof, tracked-file hygiene, recursive
example checks and their regression tests, plus hermetic harness checks and the
MQTT session test binary. **It does not run the container scenario suite.**
Opt-in live-broker Rust tests skip unless `MQTTX_REQUIRE_LIVE=1` is set; installing
a container engine alone does not enable them. The separate container entry point
and prerequisites are in the [E2E harness reference](tests/e2e/README.md).

Individual `lint`, `test`, `secrets`, `hygiene`, `examples` and `e2e` modes select
those steps; `e2e` here means the hermetic harness checks/session tests, not
`tests/e2e/run.sh`. Output is verdict lines, with full step output under
`target/ci-local/<step>.log`; failures print the last 40 lines and log path.
`Cargo.lock` pins dependencies; the minimum supported Rust version is 1.88.

`scripts/check-examples.sh` recursively checks every YAML pair in `examples/`,
runs adjacent simulator inputs, and asserts the invalid-port exit-code contract.
The [example naming and input conventions](examples/README.md) make orphan or
unrecognized YAML a failure instead of silently skipping it.

### Throttle and queue under load

One egress gate below has `throttle: 1/1s`, `queue: 2` and an accepting transport.
Ingress is unlimited. Arrivals are separated in virtual time, and the router
drives after each arrival. The bucket begins full; its next whole token after
M1 is at 1 s. Queue order is oldest to newest. This follows
[`Limiter`](src/rate/limiter.rs), [`BoundedQueue`](src/rate/queue.rs) and
[`publish_output`](src/route/router.rs), not a periodic batch limiter.

```mermaid
sequenceDiagram
    participant A as Arrivals
    participant Q as Egress queue (capacity 2)
    participant B as Token bucket (1/1s)
    participant D as Destination admission
    A->>Q: 0 ms: M1
    B->>Q: Consume initial token (1 to 0)
    Q->>D: M1 accepted, queue empty
    A->>Q: 100 ms: M2, queue [M2]
    Note over Q,B: Less than one whole token, head stays evictable
    A->>Q: 200 ms: M3, queue [M2, M3]
    A->>Q: 300 ms: M4, evict M2, queue [M3, M4]
    B->>Q: 1000 ms: one token available
    Q->>D: M3 accepted, consume token, queue [M4]
    B->>Q: 2000 ms: one token available
    Q->>D: M4 accepted, consume token, queue empty
```

[SVG fallback](docs/assets/diagrams/throttle-queue.svg).
M2 is dropped, while M3 and M4 survive in FIFO order. The queue is per session
direction, not per topic. A pending transport leaves the head queued even when a
token is available. The [architecture](ARCHITECTURE.md#the-big-picture) shows
both gates; the same policy is applied independently at ingress and egress.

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

Counters are available via `Router::stats()`, `status --json` and `/metrics`:

`/readyz` ready means subscribed and able to forward, not merely connected: ingress sessions require their full QoS 2 SUBACK after connect, reconnect or filter changes; egress-only sessions are ready on CONNACK.
The `ready` session gauge reflects that state; `connected_since` and connection counters track CONNACK independently. `/healthz` remains 200 while event loops are alive, including broker outages.

| Scope | Counters/gauges |
|---|---|
| Rule | `matched` at receive before ingress shedding; `forwarded` on accepted publish; `throttled_delayed` once when an entry first waits at a gate's head (can count once in each direction); `dropped_queue_full` at either gate; `publish_errors` on each failed admission; `dropped_topic_too_long`; `retained_prefix_suppressed` only for a nonempty prefix; optional `last_forwarded_at`, `last_drop_at` in Unix milliseconds |
| Session | `received` including nonmatches; `published` on admission; `connects`, `disconnects` on reported state transitions; optional `connected_since`; `current_queue_depth` = `ingress_queue_depth` + `egress_queue_depth` (not in-flight packets); `dropped_queue_full` per evicted entry; `throttled_delayed` per delayed head; `suspected_loop` for recently published topics received by the same session (see above) |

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
* `trace`: `retained delete; payload prefix suppressed`, with destination broker,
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
