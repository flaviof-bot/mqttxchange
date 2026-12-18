#!/usr/bin/env bash
# Validate all example pairs offline; optional arguments support isolated regression fixtures.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"
cargo build --locked -q
python3 scripts/check-examples.py --binary "$root/target/debug/mqttxchange" --root "${1:-$root/examples}"
