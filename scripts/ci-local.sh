#!/usr/bin/env bash
# The one command a worker runs. Everything CI gates on is a step here.
#
# Quiet by default (2026-12-13). Each step's full output goes to a log file and only its
# verdict lines are printed. The reason is cost, not neatness: an agent re-sends its whole
# conversation on every turn, so a verification that dumps 11 KB of build output into the
# transcript is paying for those 11 KB again on each of the turns that follow it.
#
# Nothing about what runs, or how strictly, changes — only what is echoed.
#
#   CI_LOCAL_VERBOSE=1   stream everything, as before
#   CI=true              same (CI logs are free and worth having in full)
# A failing step prints the tail of its log and the log's path, so one run is enough to
# diagnose it; there is never a need to re-run just to see what happened.
set -euo pipefail
mode=${1:-all}
logs=${CI_LOCAL_LOGS:-target/ci-local}
verbose=${CI_LOCAL_VERBOSE:-${CI:-}}
mkdir -p "$logs"
trap 'rc=$?; if (( rc == 0 )); then printf "ci-local: PASS (%s)\n" "$mode"; else printf "ci-local: FAIL (%s, rc=%s)\n" "$mode" "$rc"; fi' EXIT

# step <name> <summary-grep-pattern> -- <command...>
step() {
    local name=$1 pattern=$2; shift 3
    local log="$logs/$name.log"
    if [ -n "$verbose" ]; then "$@" 2>&1 | tee "$log"; return "${PIPESTATUS[0]}"; fi
    local rc=0
    "$@" >"$log" 2>&1 || rc=$?
    # Verdict lines only; "-" means the caller prints its own summary. grep finding
    # nothing is not a failure of the step.
    [ "$pattern" = "-" ] || grep -E "$pattern" "$log" || true
    if [ "$rc" -ne 0 ]; then
        printf '\n--- %s FAILED (rc=%s); last 40 lines of %s ---\n' "$name" "$rc" "$log" >&2
        tail -40 "$log" >&2
        printf -- '--- full log: %s ---\n' "$log" >&2
    fi
    return "$rc"
}

# One line per test binary is a dozen near-identical lines; the totals are what anyone
# reads. The per-binary detail stays in the log, and a failure prints the tail anyway.
sum_tests() {
    awk '/^test result:/ { n++; p += $4; f += $6; i += $8 }
         END { printf "tests: %d passed, %d failed, %d ignored across %d binaries\n", p, f, i, n }' "$1"
}
lint() {
    step fmt    'Diff in|^error' -- cargo fmt --all -- --check
    step clippy '^error|^warning|warnings emitted' -- cargo clippy --locked --all-targets --all-features -- -D warnings
}
test_suite() { step test - -- cargo test --locked --all-features; sum_tests "$logs/test.log"; }
secrets() {
    step build '^error' -- cargo build --locked
    step secrets 'check-secrets:|^error' -- scripts/check-secrets.sh
}
# The same leak detector CI runs. It lived only in CI until 2026-12-13, when a tracked
# file tripped it after ci-local.sh had already passed: a worker could not have caught it.
hygiene() {
    step hygiene-selftest '^OK|^hygiene: (PASS|FAIL) \(tracked' -- python3 .github/scripts/test_hygiene.py
    step hygiene '^hygiene:' -- python3 .github/scripts/hygiene.py
}
examples() {
    step examples '^check-examples:' -- scripts/check-examples.sh
    step examples-regression '^examples regression:' -- python3 scripts/test-check-examples.py
    step reference-behavior '^reference behavior:' -- python3 scripts/test-reference-behavior.py
    step reference-links '^reference:' -- python3 scripts/check-reference.py
}
e2e() {
    step broker-diagnostics '^broker diagnostics' -- python3 tests/e2e/check-broker-diagnostics.py
    step fixtures '^fixture' -- python3 tests/e2e/check-fixtures.py
    step deadline '^deadline|^independent' -- python3 tests/e2e/check-deadline.py
    step budgets '^independent' -- python3 tests/e2e/check-loop-harness.py budgets
    step e2e '^SKIP' -- cargo test --locked --all-features --test mqtt_sessions -- --nocapture
    sum_tests "$logs/e2e.log"
}
case "$mode" in
    lint) lint ;;
    test) test_suite ;;
    secrets) secrets ;;
    e2e) e2e ;;
    hygiene) hygiene ;;
    examples) examples ;;
    all) lint; test_suite; secrets; hygiene; examples; e2e ;;
    *) printf 'usage: scripts/ci-local.sh [lint|test|secrets|hygiene|examples|e2e|all]\n' >&2; exit 2 ;;
esac
