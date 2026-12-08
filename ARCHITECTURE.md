# Architecture

The binary is a thin CLI/exit-code boundary. `cli` discovers configuration and runs
an offline check. `config` owns snapshots and positioned diagnostics; `brokers`,
`rules` and `tls` declare strict Serde schemas; `duration` and `throttle` implement
pure grammars; `secret` provides zeroizing, non-serializable credential ownership;
`resolve` resolves scalar indirection before deserialization and preserves source
coordinates; `validate` enforces schema types and semantic constraints. There is
no network runtime yet. The library routes messages through in-memory transports. `route::filter::TopicFilter`
validates syntax, and `route::matcher::matches` is the router's matching seam: a
future indexed matcher need not change MQTT semantics. Filter intersection and
literal-prefix preimages share one exact language representation, including the
root-dollar exclusion and empty topic levels.

`config::plan::Plan` resolves sessions and router-ready rule bindings from an
immutable snapshot and an explicit instance string. Session broker indices refer
back to that same snapshot for TLS/credentials; the plan itself has no secrets.
Rebuild a plan with each snapshot, never reuse its indices with another snapshot.
Use session keys/client ids, not vector indices, for reload reconciliation.

`config::loopcheck` performs an iterative, budgeted endpoint DFS. Along each
elementary cycle it intersects every filter's preimage under preceding prefixes,
so pairwise overlap cannot falsely imply a global witness. For growing cycles,
all filters must end in `#`; repeated prefixes are checked until their leading
levels stabilize beyond every filter's fixed depth. This distinguishes infinite
growth from a topic that merely returns once. All symbolic work is charged to
the budget. Composite walks alternating different cycles may be missed, as
permitted by the best-effort contract; budget exhaustion warns rather than rejects.

## YAML choice

Use `yaml_serde` 0.10.7, maintained by The YAML Organization. Registry release
metadata supplied during review records its release on 2026-08-18, versus
`serde_norway` 0.9.42 on 2024-12-21 and `serde_yaml_ng` 0.10.0 on 2024-05-26.
The deprecated `serde_yaml` is excluded. The executable backend-contract test
feeds an unknown broker field and asserts rejection and its exact line/column;
it separately asserts positioned errors for malformed YAML. These tests, rather
than an API compatibility assumption, gate the choice.

`yaml_serde::Value` is the authoritative parsed representation and deserializes
into strict types after one scalar resolution walk. A `yaml-rust2` marked event
stream supplies original source coordinates, because `Value` alone loses them.
Positions cover block and flow syntax; an alias points to its use site (nested
alias fields fall back to that coordinate). A shape check prevents Serde string
coercion and gives safe, field-specific errors without quoting credential values.
Resolved numeric/boolean fields are interpreted by field type, while string
fields stay strings; indirection cannot inject collections or recurse. Diagnostics
never quote YAML parser errors, which could contain secrets. Credential collections
are rejected before traversal so their keys cannot leak through diagnostic paths;
the generated-secret regression was demonstrated failing before this guard.

Credentials use `Zeroizing<String>` ownership. Source YAML is also zeroized after
parsing; no promise is made that a general-purpose YAML parser erases all its
transient allocations. File permissions are checked on the opened file descriptor,
including effective-UID ownership for credentials. Unix supports these checks;
other platforms fail closed for file indirection. TLS checks here are readability
checks only, not certificate validation or broker reachability.

Configuration checks are one-shot, so lifecycle/warning events cannot repeat
within a check. The router's `Stats` registry owns the applicable rule/session counters; status
rendering and persistence will consume that registry in a later phase.

## Pacing primitives

`rate` holds the two per-direction pacing gates, without I/O; the router wires
them. Each session owns one `Limiter` and one `BoundedQueue` per direction,
labelled with a `GateLabel` (broker entry name and `in`/`out`).

`rate::limiter::Limiter` is a token bucket over `tokio::time::Instant`, so a wall
clock step cannot grant or withhold tokens. Capacity is `N`, refilled smoothly at
`N / window` in exact integer nanoseconds: `10/6s` grants 10 at once, then one per
600 ms, and idling refills to `N` and no further. `try_acquire(now)` never waits;
`acquire().await` sleeps until a token exists, is cancel safe, and counts one
`throttled_delayed` per call that waited. `Unlimited` grants everything.

`rate::queue::BoundedQueue` is a keep-newest FIFO ring. `push` never waits: on a
full queue it evicts and returns the oldest entry (so the caller can attribute the
drop to its rule) and counts `dropped_queue_full`. This is the invariant behind
"egress backpressure never propagates to ingress". An `unlimited` queue is bounded
by `UNBOUNDED_QUEUE_CEILING` (1,000,000 entries) and warns once per rising depth
threshold (10k, 100k, 250k, 500k; re-armed below half the threshold).

The drain order matters for keep-newest: await the token first, then pop the head.
Popping first and then waiting would hold one message outside the queue where
eviction cannot reach it, making the effective capacity `queue + 1`.

## Router and transport boundary

`Router::new` builds a plan from the same snapshot as its transforms. `receive`
never waits: it matches only that session's input rules and appends to its ingress
queue, counting matches before shedding so loss is attributable to every affected
rule. `drive` drains each ingress gate through its token bucket, transforms each
matching delivery, and appends to each destination's independent egress queue.
Each egress drains through its own bucket. **Egress backpressure never propagates
to ingress.** A full destination queue drops oldest; an unavailable transport
leaves the head in that queue, where it remains eligible for eviction.

The core has no tasks or sockets. The owner calls `poll_ingress` for each source
and `drive` on transport readiness and its returned `next_poll` timer. Each gate
gets a 64-message quantum; a zero timer means yield and poll again. A drive call
services ingress gates before egress gates, so a burst submitted before driving
may shed even with a ready destination. This explicit ordering is also the
simulator contract. Drop records are returned to the caller, never accumulated
in router state. Message observation IDs are caller labels, not packet IDs.

`Ingress::poll_receive` and `Egress::poll_publish` are the narrow message seams.
Pending publish admission **must not send or retain a message**; it registers a
waker and allows a different head on the next call. Ready success is ordered
acceptance, not a broker acknowledgement. Accepted QoS packets and packet IDs
belong to the transport and its bounded in-flight window. The token is consumed
only on successful acceptance; there is no hidden pending publish outside the
queue. A rejected publish is counted and discarded; a disconnect retains the
queued head, disables draining and calls `Egress::reset` to cancel old work and
release all packet IDs/in-flight slots. Receive-side disconnects must call
`Router::disconnected` too. Only call `connected` after reconnect and subscription
restoration; the router does not implement network backoff or resubscription.

`mqtt::fake` provides a finite ingress stream and an ordered egress recorder,
permanent blocking, N injected disconnects and a held-ACK QoS window. The 50-cycle
test populates live in-flight state before each failure and proves reset empties
it, queued work survives, counter vectors stay fixed, and publishing still works.
This proves the seam's lifecycle, not any future MQTT client's implementation.

`route::transform::Transform` is reusable by offline tools. Its optional API cap
is clamped to the MQTT 65,535-byte maximum. Retained empty payloads suppress a
nonempty payload prefix; topic prefixes, QoS and retain are otherwise preserved.

`router::Stats` is the single counter owner. Times are optional Unix milliseconds;
counts saturate. Queue depth is a live gauge and can decrease. Counters are not yet
persisted or reconciled across reload. `suspected_loop` is reserved at zero until
the runtime loop detector is implemented. Payloads are deliberately omitted from
Debug and all router logs; trace payload rendering is left to observability work.

## Offline dry runs

`offline::explain` and `offline::simulate` reuse the router; they do not reimplement it.
`explain` builds a `Router` and walks its plan in declaration order, applying
`route::matcher::matches` and `Router::transform`, which returns the same transforms
that `drive` applies. `simulate` drives a real `Router` over `FakeEgress` recorders on
a current-thread tokio runtime with a paused clock (`start_paused`,
`tokio::time::advance`). The gates read `tokio::time::Instant`, so they see virtual time
without any change to their code. This is why the library enables tokio's `test-util`
feature. The clock is paused only inside the simulator's own runtime, never in a
service runtime. Two read-only seams were added for it, and both hold no router state:

* `Progress::delivered`: id, rule and session for each accepted publish in a drive call
* `Router::queued`: the entries still waiting at each gate

The simulator advances to the earlier of the next input time and the router's
`next_poll`, then receives before it drives. That is the order the drop-selection
tests use, and `tests/offline.rs` replays that table through the simulator at both
the ingress and the egress gate.

## TLS backend: rustls (decided by building, C7)

The `tls:` schema and behaviour are unchanged; only the backend moved from
`native-tls` (system OpenSSL) to rustls. The deciding test was the static musl
build the container image needs, run on unchanged `main` (8906c3a, `native-tls`):

```
podman run --rm -v "$PWD":/w -w /w rust:1 sh -c \
  'rustup target add x86_64-unknown-linux-musl && cargo build --release --locked --target x86_64-unknown-linux-musl'
```

It fails in `openssl-sys`, which needs an OpenSSL built for musl that no Debian
package provides:

```
error: failed to run custom build command for `openssl-sys v0.9.118`
  Could not find directory of OpenSSL installation, and this `-sys` crate cannot
  proceed without this knowledge.
  $HOST = x86_64-unknown-linux-gnu
  $TARGET = x86_64-unknown-linux-musl
```

Making that work means vendoring and cross-building OpenSSL (perl, a musl C
toolchain, OpenSSL's release and CVE cadence inside our binary), or linking the
host's OpenSSL dynamically, which is what the old Ubuntu 18.04 deployment host
would then dictate. rustls removes OpenSSL from the binary and from the host.

rustls is not C-free: its crypto providers (`aws-lc-rs`, which rumqttc's
`tokio-rustls` enables by default, and `ring`, which `rustls-webpki` 0.102 pulls
in) compile C/assembly. With the same literal command, the rustls tree also stops,
because `rust:1` has no musl C compiler:

```
error: failed to run custom build command for `ring v0.17.14`
  error occurred in cc-rs: failed to find tool "x86_64-linux-musl-gcc": No such file or directory (os error 2)
```

Adding Debian's `musl-tools` package to the build stage is the whole fix:

```
podman run --rm -v "$PWD":/w -w /w rust:1 sh -c 'apt-get update -qq && apt-get install -y -qq musl-tools \
  && rustup target add x86_64-unknown-linux-musl && cargo build --release --locked --target x86_64-unknown-linux-musl'
    Finished `release` profile [optimized] target(s) in 42.96s
$ ldd target/x86_64-unknown-linux-musl/release/mqttxchange
        statically linked
```

and that 8.5 MB binary runs unchanged in an Alpine image (`mqttxchange --version`
inside `eclipse-mosquitto:2`). The `Containerfile` build stage must therefore
install `musl-tools`; nothing else is needed at run time.

Mapping, so behaviour stays identical: `tls: true` trusts the system store
(`rustls-native-certs`: the platform bundle, honouring `SSL_CERT_FILE` and
`SSL_CERT_DIR`); `ca_file` adds its PEM certificates to that store, as
OpenSSL's `add_root_certificate` did; `client_cert`/`client_key` remain a PEM
chain and a PKCS#8 PEM key; `insecure_skip_verify` accepts any certificate and
name (handshake signatures are still checked). The rustls provider is set
explicitly (`aws-lc-rs`) so that two compiled-in providers never make the
process-default choice ambiguous.

`mqtt::failure::classify` is the single classification of connection errors
for sessions and `--probe`: auth-failure, refused, tls-failure (with a stable
`reason`, e.g. `certificate-unknown-issuer`, `client-certificate-required`),
timeout, unreachable. It inspects the rustls error inside rumqttc's I/O errors,
because a TLS 1.3 server rejects a client certificate only after the client's
side of the handshake is done, so that alert arrives on the CONNACK read.
Because that alert is often lost to the TCP reset that follows it, a TLS
connection that is established and then dropped before CONNACK is reported as
`tls-failure reason=closed-after-handshake`; a refused TCP connect stays
`unreachable`. Known limit: in the live test against Mosquitto the drop arrives
as an error that rumqttc does not distinguish from a TCP failure, so a missing
client certificate can still be reported as `unreachable` (fast, never as a
timeout); the client never received the alert that would prove it was TLS.
Raw library errors are still never formatted.

## Status: one registry, one report

The router's `Stats` is the only place a counter changes, on the same call that
performs the action. `status::report::Report::build` is the only rendering of it:
the socket answer, the snapshot file, `status --json`, the `SIGUSR1` dump and the
periodic summary all come from that one structure, so they cannot drift apart.
Groupings (`Report::table`) compute `TOTAL` from the rows they show.

The service loop owns the registry, so the socket task never touches it. Once a
second the loop publishes a fresh report into a shared, immutable string, and the
socket answers from that string. A slow or hostile client can therefore hold
neither the router nor a lock that the router needs. All-time totals are a
baseline (`History`, keyed by rule identity and session key) plus the live
registry; the baseline comes from the snapshot at startup, and `SIGUSR2` takes the
current all-time view as the new baseline before zeroing the live counters.

Reload marks: `Router::inherit` records which active rules were not in the old
router, and keeps removed rules as retired rows after the active ones. The report
labels them `added` and `removed`.

JSON is written with the crate's small ordered writer and read back with the YAML
deserializer that the configuration already uses (JSON is valid YAML 1.2), so the
status code adds no dependency.
