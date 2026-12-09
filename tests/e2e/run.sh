#!/usr/bin/env bash
# The sole public entry point; scenarios are discovered, never listed here.
set -euo pipefail
HERE=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
source "$HERE/lib.sh"
e2e_engine
exec python3 "$HERE/driver.py" "$@"
