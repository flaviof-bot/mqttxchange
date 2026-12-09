#!/usr/bin/env bash
# Shell prerequisites. Stateful helpers live in lib.py for bounded I/O and cleanup.
e2e_engine() {
    CONTAINER_ENGINE=${CONTAINER_ENGINE:-podman}
    if ! command -v "$CONTAINER_ENGINE" >/dev/null 2>&1; then
        if command -v docker >/dev/null 2>&1; then
            CONTAINER_ENGINE=docker
        else
            printf 'e2e: neither requested engine (%s) nor docker exists\n' "$CONTAINER_ENGINE" >&2
            exit 2
        fi
    fi
    export CONTAINER_ENGINE
    command -v python3 >/dev/null 2>&1 || { printf 'e2e: Python 3 is required\n' >&2; exit 2; }
    [[ $(uname -s) == Linux ]] || { printf 'e2e: Linux host networking is required\n' >&2; exit 2; }
}
