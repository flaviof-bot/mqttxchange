<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/logo-dark.svg">
    <img src="docs/assets/logo.svg" alt="mqttxchange" width="520">
  </picture>
</p>

# mqttxchange

[![CI](https://github.com/flavio-fernandes/mqttxchange/actions/workflows/ci.yml/badge.svg)](https://github.com/flavio-fernandes/mqttxchange/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Rust: 1.88+](https://img.shields.io/badge/Rust-1.88%2B-orange.svg)](Cargo.toml)

**Move MQTT messages between brokers, the way you'd explain it out loud:** *take whatever shows up
on this topic over here, and publish it over there.*

Two small YAML files, one static binary, and nothing to change on any broker.

> ### 🚧 Status: early development
>
> Working toward **v0.1.0**. There is no published release or container image yet;
> build from source with the quickstart below. `main` is still in development.

## Quickstart: watch a message cross two brokers

From a clone of this repository, with Docker and Compose installed:

```sh
docker compose up --build
```

Or use **`podman compose up --build`** with Podman and a Compose provider installed.
No configuration editing, credentials, host broker, or second terminal is needed.
The bundled `demo` service publishes to broker A and prints the message received
from broker B after mqttxchange changes its topic and payload:

```text
bridged/demo/hello edge:hello
demo: PASS (broker-a -> mqttxchange -> broker-b)
```

Wait for the **first** Rust/musl build and image downloads.
With images built, the demo is designed to finish within a minute; it waits for
broker health and uses retained QoS 1 delivery rather than a startup sleep.
The demo exits successfully while the bridge and brokers keep running. Ctrl-C
stops the foreground stack; `docker compose down` (or `podman compose down`)
removes its containers. Add `--volumes` to discard persisted status counters.
No broker or metrics port is published to your host. The anonymous, plaintext
brokers are isolated demo services, **not a production security configuration**.
The image targets **x86-64**; see [container operation](DEPLOY.md#container-operation)
for architecture, mounts, healthchecks and runtime restrictions.

## Why you might want it

- **It is just an MQTT client.** You never need admin rights on the brokers you are bridging — a
  client account with permission to subscribe and publish is enough. That means you can bridge a broker you don't own.
- **It won't melt the far end.** If the other side is a Raspberry Pi, someone else's server, or a
  cloud plan with a message quota, say `throttle: 10/6s` and give it a `queue`. Under a flood it
  keeps the **newest** messages and drops the stale ones, which is almost always what you actually
  wanted.
- **You can test your config without a broker.** `mqttxchange explain --topic home/kitchen/temp`
  tells you which rules match and exactly what comes out the other side. `simulate` runs your whole
  config, throttles and all, on a virtual clock — so you can put it in your own CI.
- **It tells you what it's doing.** Clear logs at the level you ask for, and `mqttxchange status`
  for a live table of what every rule has forwarded, throttled and dropped.
- **It survives the network.** Every connection reconnects on its own with backoff, resubscribes,
  and drains what it buffered while the link was down.
- **It's written in Rust**: there's no garbage collector, no runtime to install, and no `unsafe`
  in this project's Rust source (dependencies are a separate audit).
- **It's boring to run.** `systemd` with a watchdog and `SIGHUP` reload on a plain VM, or a
  container with `podman compose up`. Same binary either way.

**`throttle` + `queue` trade delivery for freshness:** a shed message already acknowledged to
its source broker may never reach the destination. This is not a store-and-forward broker.
See [delivery and queue semantics](CONFIGURATION.md#routing-retained-clears-and-runtime-accounting).

Strict YAML, TLS (including mutual TLS), shared or `unique` sessions, topic/payload prefixes,
best-effort loop detection and optional Prometheus metrics are available on `main`.
The [documentation](#documentation) below covers their limits and operation.

## How you configure it

Two files. `brokers.yaml` says *where*:

```yaml
brokers:
  - name: edge
    host: broker-a.invalid
  - name: hub
    host: broker-b.invalid
    throttle: 10/6s
    queue: 200
```

`rules.yaml` says *what*:

```yaml
rules:
  - in: edge
    out: hub
    topic: home/+/temp
    topic_prefix: "site1/"
    prefix: "edge1:"
```

QoS and the retain flag pass through untouched — what goes in is what comes out.
See the [full schema](CONFIGURATION.md#schema) for defaults, TLS, authentication and validation.

Every scalar accepts `${VAR}` or `file:/path/to/value`; an unset variable is fatal at startup.
Never put literal credentials in a public repo. Credential files must be 0600 or 0400,
owned by the running user. See [sources and secrets](CONFIGURATION.md#sources-and-secrets)
for exact file contents, safe delivery recipes and diagnostics.

## Test it offline

No broker needed. `explain` shows what every rule does with one message, and why:

```text
$ mqttxchange explain --topic home/kitchen/temp --payload 21.5
MATCH    rule[0]  edge -> hub  topic home/+/temp
  out topic    site1/home/kitchen/temp  (topic_prefix "site1/")
  out payload  edge1:<payload>  (prefix 6B + payload 4B = 10 bytes)
...
```

`simulate --input traffic.txt` replays timed messages through the real throttles and
queues on a virtual clock. It prints what each broker would receive, in order, and what
would be dropped and why. The output is deterministic, so you can diff it in your own
CI. See [CONFIGURATION.md](CONFIGURATION.md#offline-dry-runs-explain-and-simulate).

## Why not just…

**Mosquitto's built-in bridge** — it's good, and if you own the broker and only need plain
forwarding, use it. Its [bridge configuration](https://mosquitto.org/man/mosquitto-conf-5.html)
lives in the broker's config; mqttxchange runs separately as a client, with its own
per-broker pacing, keep-the-newest queues and offline `explain`/`simulate`.

**Node-RED** — excellent when you want a visual flow and transformation logic. Heavier: a
runtime, a GUI, and a flow file to version.

**`mosquitto_sub | mosquitto_pub` in a shell loop** — everybody starts here. It's where the
reconnect handling, the rate limiting and the "which rule matched?" question come from.

## Documentation

- [ARCHITECTURE](ARCHITECTURE.md) — implementation boundaries, design choices and extension points.
- [CONFIGURATION](CONFIGURATION.md) — YAML schema, secrets, routing, pacing and offline dry runs.
- [DEPLOY](DEPLOY.md) — systemd installation, container operation, reloads and deployment checks.
- [LIFECYCLE](LIFECYCLE.md) — startup, shutdown, signals, watchdog and reload behavior.
- [MQTT-SESSIONS](MQTT-SESSIONS.md) — connections, TLS, reconnects and MQTT session limits.
- [OBSERVABILITY](OBSERVABILITY.md) — logging and optional HTTP health, readiness and metrics.
- [STATUS](STATUS.md) — live counters, the local status socket and persisted snapshots.
- [E2E HARNESS](tests/e2e/README.md) — container-suite quick start, scenarios and diagnostics.
- [CONTRIBUTING](CONTRIBUTING.md) — building, testing and contributing changes.
- [SECURITY](SECURITY.md) — reporting vulnerabilities privately and handling sensitive data.

## License

MIT. See [LICENSE](LICENSE).