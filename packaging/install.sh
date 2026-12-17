#!/usr/bin/env bash
# Build as the invoking user; use noninteractive sudo only for system changes.
set -Eeuo pipefail
umask 077
stage=arguments
work=
cleanup() {
    local rc=$?
    trap - EXIT
    if [[ -n $work ]]; then
        rm -f -- "$work/mqttxchange" "$work/mqttxchange.service" "$work/10-user.conf"
        rmdir -- "$work"
    fi
    if (( rc != 0 )); then
        printf 'install: FAILED during %s (exit %s); installation is NOT verified. See DEPLOY.md for recovery.\n' "$stage" "$rc" >&2
    fi
    exit "$rc"
}
trap cleanup EXIT
fail() { printf 'install: %s\n' "$*" >&2; exit 1; }
usage() { printf 'usage: %s [--dry-run] [--config-dir /absolute/path] [--user NAME] [--group NAME]\n' "$0"; }
dry_run=false
config_dir=/etc/mqttxchange
service_user=mqttxchange
service_group=mqttxchange
user_set=false
group_set=false
dropin=/etc/systemd/system/mqttxchange.service.d/10-user.conf
while (( $# )); do
    case $1 in
        --dry-run) dry_run=true; shift ;;
        --config-dir) (( $# >= 2 )) || fail '--config-dir requires a path'; config_dir=$2; shift 2 ;;
        --user) (( $# >= 2 )) || fail '--user requires a name'; service_user=$2; user_set=true; shift 2 ;;
        --group) (( $# >= 2 )) || fail '--group requires a name'; service_group=$2; group_set=true; shift 2 ;;
        --help|-h) usage; exit 0 ;;
        *) usage >&2; fail "unknown argument: $1" ;;
    esac
done
# Preserve our managed override on upgrades without flags. Never source a file.
# Refuse unknown content rather than guessing the identity used for verification.
if [[ -e $dropin || -L $dropin ]]; then
    [[ -f $dropin && ! -L $dropin && -r $dropin ]] || fail 'managed account drop-in must be a readable regular file'
    seen_user=false; seen_group=false; seen_section=false
    while IFS= read -r line || [[ -n $line ]]; do
        case $line in
            '[Service]') $seen_section && fail 'duplicate drop-in section'; seen_section=true ;;
            User=*) if ! $seen_section || $seen_user; then fail 'invalid drop-in user'; fi; seen_user=true
                if ! $user_set; then service_user=${line#User=}; fi ;;
            Group=*) if ! $seen_section || $seen_group; then fail 'invalid drop-in group'; fi; seen_group=true
                if ! $group_set; then service_group=${line#Group=}; fi ;;
            *) fail 'unrecognized managed account drop-in; review it before installing' ;;
        esac
    done < "$dropin"
    if ! $seen_user || ! $seen_group; then fail 'incomplete managed account drop-in'; fi
fi
# Conservative names prevent option injection and shell/systemd expansion.
[[ $service_user =~ ^[a-z_][a-z0-9_-]{0,31}$ ]] || fail 'invalid service user name'
[[ $service_group =~ ^[a-z_][a-z0-9_-]{0,31}$ ]] || fail 'invalid service group name'
# Deliberately exclude shell/systemd expansion, whitespace and dot components.
# PrivateTmp/ProtectHome make those locations unusable for the running service.
[[ $config_dir =~ ^/([A-Za-z0-9_-]+/)*[A-Za-z0-9_-]+$ ]] || fail 'config directory must be an absolute path of letters, digits, underscores, hyphens and slashes (no trailing slash)'
case "$config_dir/" in
    /home/*|/root/*|/tmp/*|/var/tmp/*|/run/*) fail 'config directory must be persistent and outside home, root, tmp and run trees' ;;
esac
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)
cd -- "$root"
stage=toolchain
for tool in cargo rustc; do command -v "$tool" >/dev/null || fail "missing $tool; install the crate's supported Rust toolchain"; done
minimum=
while IFS= read -r line; do
    if [[ $line =~ ^rust-version[[:space:]]*=[[:space:]]*\"([0-9]+\.[0-9]+(\.[0-9]+)?)\" ]]; then
        minimum=${BASH_REMATCH[1]}
        break
    fi
done < Cargo.toml
[[ -n $minimum ]] || fail 'cannot read rust-version from Cargo.toml'
version_ok() {
    local actual=$1 wanted=$2 a b c x y z
    [[ $actual =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || return 1
    IFS=. read -r a b c <<< "$actual"
    IFS=. read -r x y z <<< "$wanted"
    c=${c:-0}; z=${z:-0}
    (( a > x || (a == x && b > y) || (a == x && b == y && c >= z) ))
}
for tool in cargo rustc; do
    output=$("$tool" --version)
    read -r name version _ <<< "$output"
    if [[ $name != "$tool" ]] || ! version_ok "$version" "$minimum"; then
        fail "$tool must be a stable release >= $minimum (found $version)"
    fi
    printf 'install: %s %s >= %s OK\n' "$tool" "$version" "$minimum"
done
run() {
    if $dry_run; then
        printf 'DRY-RUN:'; printf ' %q' "$@"; printf '\n'
    else
        "$@"
    fi
}
as_root() {
    if (( EUID == 0 )); then run "$@"; else run sudo -n -- "$@"; fi
}
# systemd, not a shell, interprets the optional environment file. Credentials are
# never sourced, echoed, or supplied on a command line. The probe has its own IDs.
verify_binary() {
    local binary=$1 mode
    for mode in --check --probe; do
        as_root systemd-run --quiet --wait --pipe --property=Type=oneshot \
            "--property=User=$service_user" "--property=Group=$service_group" \
            "--property=EnvironmentFile=-$config_dir/mqttxchange.env" \
            -- "$binary" --brokers "$config_dir/brokers.yaml" --rules "$config_dir/rules.yaml" "$mode"
    done
}
if $dry_run; then
    printf 'DRY-RUN: require systemd >= 237, build tools, and noninteractive sudo (unless root)\n'
    printf 'DRY-RUN: serialize installer; refuse symlink/non-regular config files\n'
else
    stage=prerequisites
    for tool in systemctl systemd-run systemd-analyze install mktemp flock getent id groupadd useradd realpath; do
        command -v "$tool" >/dev/null || fail "missing required command: $tool"
    done

    if (( EUID != 0 )); then sudo -n true || fail 'noninteractive sudo is required'; fi
    read -r _ systemd_version _ < <(systemctl --version)
    if [[ ! $systemd_version =~ ^[0-9]+$ ]] || (( systemd_version < 237 )); then
        fail 'systemd >= 237 is required'
    fi
    # Lock the common source checkout; concurrent installers must not share Cargo output.
    exec 9>packaging/.install.lock
    flock -n 9 || fail 'another installer is using this checkout'
    [[ $(realpath -m -- "$config_dir") == "$config_dir" ]] || fail 'config directory must not contain symlinks'
    for file in brokers.yaml rules.yaml mqttxchange.env; do
        [[ ! -L $config_dir/$file ]] || fail "refusing symlink: $config_dir/$file"
        [[ ! -e $config_dir/$file || -f $config_dir/$file ]] || fail "not a regular file: $config_dir/$file"
    done
fi
stage=build
# Fixed target directory prevents caller CARGO_TARGET_DIR from changing the install source.
run cargo build --release --locked --target-dir "$root/target"
stage=account
if $dry_run; then
    printf 'DRY-RUN: if group %s is absent: groupadd --system -- %s\n' "$service_group" "$service_group"
    printf 'DRY-RUN: if user %s is absent: useradd --system --no-create-home --home-dir /nonexistent --shell /usr/sbin/nologin --gid %s -- %s\n' "$service_user" "$service_group" "$service_user"
else
    if ! getent group "$service_group" >/dev/null; then
        as_root groupadd --system -- "$service_group"
    fi
    if ! id -u "$service_user" >/dev/null 2>&1; then
        as_root useradd --system --no-create-home --home-dir /nonexistent --shell /usr/sbin/nologin --gid "$service_group" -- "$service_user"
    fi
    [[ $(id -u "$service_user") != 0 ]] || fail 'service user must not be privileged'
fi
stage=configuration
as_root install -d -o 0 -g "$service_group" -m 0750 -- "$config_dir"
for file in brokers rules; do
    if [[ -e $config_dir/$file.yaml ]]; then
        printf 'install: preserving existing %s/%s.yaml (contents and permissions)\n' "$config_dir" "$file"
    elif $dry_run; then
        printf 'DRY-RUN: seed %s/%s.yaml from examples/%s.example.yaml at 0640 %s:%s only if absent\n' "$config_dir" "$file" "$file" "$service_user" "$service_group"
    else
        # Link an already permissioned file into place without overwriting, even if
        # another installer/editor creates the destination after the existence check.
        as_root install -o "$service_user" -g "$service_group" -m 0640 "examples/$file.example.yaml" "$config_dir/.$file.seed"
        as_root ln -- "$config_dir/.$file.seed" "$config_dir/$file.yaml"
        as_root rm -- "$config_dir/.$file.seed"
        printf 'install: seeded %s/%s.yaml; edit placeholders before deployment can pass\n' "$config_dir" "$file"
    fi
done
stage=candidate-validation
if $dry_run; then
    printf 'DRY-RUN: stage release binary and unit; replace /etc/mqttxchange with %s in unit\n' "$config_dir"
    printf 'DRY-RUN: systemd-analyze verify staged/mqttxchange.service (candidate ExecStart)\n'
    verify_binary /staged/mqttxchange
else
    work=$(mktemp -d /tmp/mqttxchange-install.XXXXXXXX)
    chmod 0755 "$work"
    install -m 0755 target/release/mqttxchange "$work/mqttxchange"
    unit=$(<packaging/mqttxchange.service)
    unit=${unit//\/etc\/mqttxchange/$config_dir}
    # Verify against the staged executable even on a first install.
    printf '%s\n' "${unit//\/usr\/local\/bin\/mqttxchange/$work\/mqttxchange}" > "$work/mqttxchange.service"
    systemd-analyze verify "$work/mqttxchange.service"
    verify_binary "$work/mqttxchange"
    printf '%s\n' "$unit" > "$work/mqttxchange.service"
fi
stage=install
as_root install -d -o 0 -g 0 -m 0755 /usr/local/bin
as_root install -o 0 -g 0 -m 0755 "${work:-/staged}/mqttxchange" /usr/local/bin/.mqttxchange.new
as_root mv -f -- /usr/local/bin/.mqttxchange.new /usr/local/bin/mqttxchange
as_root install -o 0 -g 0 -m 0644 "${work:-/staged}/mqttxchange.service" /etc/systemd/system/mqttxchange.service
# Keep the shipped unit generic, including on upgrades without flags. Explicit
# default flags reset this managed file without deleting other operator drop-ins.
if [[ $service_user != mqttxchange || $service_group != mqttxchange || -e $dropin ]]; then
    if $dry_run; then
        printf 'DRY-RUN: write %s: [Service] User=%s Group=%s\n' "$dropin" "$service_user" "$service_group"
    else
        printf '[Service]\nUser=%s\nGroup=%s\n' "$service_user" "$service_group" > "$work/10-user.conf"
    fi
    as_root install -d -o 0 -g 0 -m 0755 -- "${dropin%/*}"
    as_root install -o 0 -g 0 -m 0644 "${work:-/staged}/10-user.conf" "$dropin"
fi
for helper in reload_config_mqttxchange.sh tail_log_mqttxchange.sh; do
    as_root install -o 0 -g 0 -m 0755 "packaging/$helper" "/usr/local/bin/$helper"
done
stage=activation
as_root systemctl daemon-reload
as_root systemctl enable --now mqttxchange.service
# enable --now does not replace an already running binary. Restart is explicit
# on upgrades too, so success cannot describe a process running the old image.
as_root systemctl restart mqttxchange.service
stage=post-install-verification
as_root systemctl is-active --quiet mqttxchange.service
verify_binary /usr/local/bin/mqttxchange
if $dry_run; then
    printf 'install: dry-run complete; no build, writes, network probes or service changes performed\n'
else
    printf 'install: PASS (active, configuration checked, all brokers probed)\n'
fi
