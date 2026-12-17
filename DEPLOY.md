# Deployment

## Linux service deployment

The supported baseline is Ubuntu 18.04.6 with **systemd 237** and the stable Rust
minimum specified by `Cargo.toml`
(currently 1.88). Deployment is an **operator action on the intended machine**;
CI and packaging tests do not access it. Build on that machine (or a matching
ABI environment), not on a newer glibc distribution and then copy its binary.

## Prepare and install

Install a C compiler/linker, CMake, Git, CA certificates, and a supported stable
Rust toolchain including both `cargo` and `rustc`. The installer does not install
or upgrade Rust. Run it as the source checkout's owner with noninteractive sudo
available; it builds as that user, not through sudo. Root invocation also works.
Use a trusted, reviewed checkout. Do not run two installers from different
checkouts concurrently; the lock only serializes one checkout.

```sh
packaging/install.sh --dry-run
packaging/install.sh --config-dir /etc/mqttxchange
```

`--config-dir` defaults to `/etc/mqttxchange`. It must be an absolute path made
of letters, digits, underscores, hyphens and slashes, without a trailing slash,
dot components or symlinks. Home directories, `/root`, `/tmp`, `/var/tmp` and
`/run` are rejected: configuration must survive reboot and remain visible through
the service's `ProtectHome` and `PrivateTmp` restrictions. The installer renders
**both** the unit's explicit config arguments and its optional environment-file
path for the selected directory. This does not create another service instance.

The installer:

1. Reads the crate's `rust-version`, rejects either tool below it (and rejects
   prerelease versions), and checks prerequisites before any build/system writes.
   `--dry-run` really checks the toolchain, but only prints the remaining actions:
   it needs neither root nor an existing `mqttxchange` account and performs no build,
   writes, broker connection or service-manager action.
2. Runs `cargo build --release --locked --target-dir <checkout>/target`. Creates
   the selected group and user only when absent: a system account with no home
   creation and `/usr/sbin/nologin` as its shell. Existing accounts are not modified.
   Both names default to `mqttxchange`; the service must not run with UID 0.
3. Creates the config directory as `0750 root:<group>`. Seeds `brokers.yaml` and
   `rules.yaml` from `examples/*.example.yaml` as **0640 <user>:<group> only when absent**.
   Existing contents and file modes/owners are preserved; review their permissions
   yourself. Symlink/non-regular config and environment files are refused.
   A no-clobber link makes seed publication fail rather than overwrite a racing edit.
4. Stages the candidate executable and rendered unit. Runs `systemd-analyze verify`
   on that unit, then the candidate's `--check` and `--probe` as the selected user/group, with systemd
   loading the same optional `mqttxchange.env` as the service. A failed candidate
   does not replace the installed executable/unit or restart the current service.
5. Installs the executable atomically as `/usr/local/bin/mqttxchange`, the unit as
   `/etc/systemd/system/mqttxchange.service`, and the two helper scripts in
   `/usr/local/bin`. Runs `systemctl daemon-reload`, `systemctl enable --now`,
   then an explicit `restart` so an upgrade cannot leave the old binary running.
   This restart resets since-boot counters, not persisted all-time totals.
6. Requires `systemctl is-active --quiet`, then repeats `--check` and `--probe`
   using the installed binary as the selected user/group. Only then prints `install: PASS`.

**The examples are not a live deployment.** They use reserved placeholder
endpoints and may refer to unset environment variables. On a fresh machine the
first attempt seeds them and then fails validation/probing, without activating
the service. Edit both files and supply credentials before retrying, or provision
reviewed config files before the first invocation. Never put real configs,
credentials or private keys in this public repository. Configure the optional
`<config-dir>/mqttxchange.env` as `0600 root:root`, in systemd `EnvironmentFile`
syntax, not a shell script. The installer never creates, sources or prints it.
For example, choose a distinct non-secret `MQTTXCHANGE_INSTANCE=bridge-a` and use
`${MQTTX_BROKER_PASSWORD}` substitutions in YAML, or `file:` credentials described
in [CONFIGURATION.md](CONFIGURATION.md). Keep file credentials/TLS material outside
home and temporary directories, readable by `mqttxchange`, and never world-readable.

Re-running preserves live YAML and replaces the program/unit/helpers. Failures
are nonzero and name their phase; **this is not a transactional rollback**. Seeded
files may remain after prevalidation fails. If a system write or activation fails
later, inspect `systemctl status mqttxchange.service` and the journal, fix the
reported cause, and rerun. If an old installation must be restored, reinstall its
reviewed revision instead. Do not treat a partially completed run as a deployment.
A failed post-install probe can leave an active, reconnecting service; explicitly
stop it if that is not wanted. No existing environment file is overwritten.

## Using an existing service account

```sh
packaging/install.sh --dry-run --user someoneelse --group servicegroup
packaging/install.sh --user someoneelse --group servicegroup
```

Names must start with a lowercase letter or underscore, followed by lowercase
letters, digits, underscores or hyphens (at most 32 characters). The flags are
independent: `--user someoneelse` alone still defaults the group to `mqttxchange`
on a first install. Use the chosen identity in the status commands below and
grant it access to existing YAML and secret files; these are never chowned for you.

Overrides are installed in
`/etc/systemd/system/mqttxchange.service.d/10-user.conf`, not in the shipped unit.
An existing managed drop-in is read as data and retained when flags are omitted
on upgrade. Explicit flags override its respective values; pass both
`--user mqttxchange --group mqttxchange` to reset both defaults. Unknown or malformed
managed content is refused. Other drop-ins remain operator-owned: review them for
conflicting `User=`/`Group=` settings before deployment. Account creation and
drop-in actions are printed, never performed, by `--dry-run`.

## What verification proves (and what it does not)

* `systemd-analyze verify /etc/systemd/system/mqttxchange.service` must be clean
  **on the destination's systemd 237** before accepting deployment. All unit
  hardening directives are supported there; `StateDirectory` arrived in 235.
  Container parsing is useful evidence, not proof of kernel/cgroup enforcement.
* `is-active` plus `Type=notify` proves that startup reached application readiness.
  This readiness means sessions were created, **not** that brokers are connected.
* `--check` loads both YAML files, secret references and local TLS material,
  resolves the plan and checks loop safety. It does not contact brokers.
* `--probe` connects to every broker with separate probe client IDs, checks the
  connection/authentication/TLS result, and exits nonzero if any fail. It does
  not publish a test message or prove topic ACLs, subscriptions or end-to-end routing.
* After installation, prove the intended routing with controlled traffic and
  inspect counters/logs. Confirm status snapshots persist across a planned stop
  and start. These are **human deployment gates**, not claims made by dry-run.

## Reload and logs

```sh
reload_config_mqttxchange.sh
tail_log_mqttxchange.sh
# Or directly:
sudo systemctl reload mqttxchange.service
sudo journalctl -u mqttxchange.service --since '1 day ago' --no-pager
```

The wrappers use the conventional service-specific `reload_config_*` and
`tail_log_*` names, fail on command errors, and use noninteractive sudo when not
root. The tail wrapper follows the latest 100 lines and accepts extra journalctl
filters. `SIGHUP` reloads without a process restart. Invalid config retains the
old configuration, sessions, queues and counters; **sending the signal is not
proof the reload was accepted**. Check the journal for its outcome.

Systemd loads environment variables at process start. Editing `mqttxchange.env`
therefore requires a restart, not SIGHUP; file-backed secrets can be reread on
reload. The service uses `Restart=always`, a five-second restart delay, a
60-second watchdog and a 30-second stop timeout (above the default five-second
drain deadline). Watchdog health is event-loop liveness, not broker reachability.

## Duplicate client IDs look like a broken network

**Two instances on same-named hosts can generate the same MQTT client IDs.**
The broker accepts one and kicks the other off; each reconnect kicks its peer
back off, forever. This looks exactly like network trouble: repeating connects,
disconnects and backoff even though DNS, credentials and the network are fine.
Compare the `session planned` client IDs and broker logs before troubleshooting
cables or firewalls. Give each deployment a distinct `MQTTXCHANGE_INSTANCE` in
its environment file (then restart), or an explicit `--client-id-prefix` in a
reviewed unit override. The hostname is only the fallback. Do not run a second
foreground daemon with the same identity to test an already-running service.

## Counters after a day of traffic

The unit explicitly stores snapshots at **`/var/lib/mqttxchange/status.yaml`**,
a versioned YAML file, not JSON. `StateDirectory=mqttxchange` makes that durable
and writable by `mqttxchange` even with `ProtectSystem=strict`. `RuntimeDirectory` provides
`/run/mqttxchange/status.sock`, which is temporary and removed on stop. Keeping
only the runtime directory would lose persistence. The bare CLI still defaults
to a snapshot beside its socket; always use the explicit service snapshot path
when reading offline history.

```sh
sudo -u mqttxchange /usr/local/bin/mqttxchange status --status-socket /run/mqttxchange/status.sock --status-file /var/lib/mqttxchange/status.yaml
sudo -u mqttxchange /usr/local/bin/mqttxchange status --by broker --totals-only --status-socket /run/mqttxchange/status.sock --status-file /var/lib/mqttxchange/status.yaml
sudo -u mqttxchange /usr/local/bin/mqttxchange status --by session --json --status-socket /run/mqttxchange/status.sock --status-file /var/lib/mqttxchange/status.yaml
```

After a day, compare `since boot / all time`, `forwarded`, `throttled_delayed`,
`dropped_queue_full`, `publish_errors`, `last_drop_at` and the session
`connects`/`disconnects` and current queue-depth gauges. `TOTAL` sums rule events,
not both ends of a hop; forwarded means transport admission, not a broker ACK.
Save two JSON reports if you need a strict 24-hour delta rather than a since-boot
interval. See [STATUS.md](STATUS.md) for the complete counter semantics.

The client labels offline results `SNAPSHOT (socket unreachable; not live)` and
reports their age. Snapshots are atomic, normally every 30 seconds and at clean
shutdown; a crash can lose counts since the last successful write. Read the
journal for persistence errors and check snapshot freshness: a running process
alone is not proof that history is being saved. No HTTP listener is enabled by
this unit; the local Unix status socket is the monitoring interface.

## Container operation

The [Containerfile](Containerfile) builds a static **x86-64 musl** binary with
`http-metrics`, using a multi-stage build and an Alpine runtime. This image targets
x86-64; other architectures need x86-64 emulation or a different build target.
Nothing is pushed to a registry. Compose runs UID/GID **10001**, drops **all
capabilities**, sets **no-new-privileges**, and makes the root filesystem read-only.
These are runtime restrictions: enforce them too if you run the image without Compose.

The default command expects `brokers.example.yaml` and `rules.example.yaml` under
`/etc/mqttxchange`, mounted **read-only**. The Compose examples live in
[`examples/compose`](examples/compose). It also requires:

- A writable **named volume at `/run/mqttxchange`**, UID/GID 10001 and mode 0750,
  for the status socket. Docker and Podman seed a fresh volume with the image's
  directory ownership; this avoids engine-specific tmpfs ownership options.
  Graceful shutdown removes the socket; startup replaces only a confirmed stale
  socket after an unclean exit. Do not share this volume between bridge instances.
- A writable **volume at `/var/lib/mqttxchange`**, owned by UID/GID 10001, for atomic
  status snapshots (`status.yaml`). Compose initializes a named volume from the
  image's owned directory; pre-existing volumes/bind mounts need that ownership.
- The loopback listener **`--metrics-listen 127.0.0.1:9090`**. BusyBox `wget` checks
  `/healthz`; `/readyz` additionally requires active forwarding subscriptions.
  Compose declares this healthcheck explicitly too, since OCI image conversion
  can omit the Containerfile's healthcheck metadata.

Check health without publishing HTTP:

```sh
docker compose exec mqttxchange wget -S -O /dev/null http://127.0.0.1:9090/healthz
```

Replacing the image command replaces **all** defaults; preserve the listener and
both status paths, or update the healthcheck/mounts accordingly. Use a directory
mount for configs so atomic host-side config replacements remain visible.
The image contains CA roots for TLS brokers; supply credentials at runtime (see
[sources and secrets](CONFIGURATION.md#sources-and-secrets)), never in a build context.

The static image and Compose check run in a **separate CI job**. The existing
`tests/e2e/run.sh` exercises a feature-enabled host binary locally; it is not
currently run by hosted CI. Dependency advisory, license and source checks
(`cargo deny --locked check`) run weekly and on manual dispatch, not on every PR.
