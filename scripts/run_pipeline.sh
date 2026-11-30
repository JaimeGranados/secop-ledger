#!/usr/bin/env bash
# Daily pipeline for Linux (the GitHub Actions runner). Same steps as run_collector.ps1, plus the
# cloud steps at the end:
#   collect -> silver -> changes -> dbt -> checks -> push (to the bucket) -> retention (local + bucket)
# Each step only runs if the previous one worked. A failed step sends an alert (ntfy) and stops the
# run with that step's code. Heartbeat (healthchecks.io): 'start' first, 'exit <code>' last.
# Exit code: the failed step's code, else the checks' code (0 OK, 5 = a FAIL data check).
#
# A FAIL data check (5) still pushes the day: the files are a true record of what the source said
# that day, and tomorrow's run compares with today's snapshot (same as on the PC).
set -uo pipefail  # no -e: every exit code is read by hand

cd "$(dirname "$0")/.."
log_dir="${SECOP_DATA_DIR:-data}/logs"
mkdir -p "$log_dir"
log="$log_dir/collect-$(date +%F).log"

# Runs a command; its output goes to the log file (for the alert and heartbeat tails) AND to the
# job log on GitHub.
run() {
    "$@" 2>&1 | tee -a "$log"
    return "${PIPESTATUS[0]}"
}

stop_run() {
    run uv run python -m secop_ledger.monitor.heartbeat exit "$1" --log "$log"
    exit "$1"
}

# step <name> <command...>
step() {
    local name=$1 code
    shift
    echo "::group::$name"  # a foldable section in the GitHub job log
    run "$@"
    code=$?
    echo "::endgroup::"
    if [ "$code" -ne 0 ]; then
        run uv run python -m secop_ledger.monitor.notify --step "$name" --exit-code "$code" --log "$log"
        stop_run "$code"
    fi
}

run uv run python -m secop_ledger.monitor.heartbeat start

step collect uv run python -m secop_ledger.ingest.collect

# --collect-only: the lake on the runner is incomplete (the B2 pull stopped at its daily budget).
# Silver needs yesterday's snapshot, but collect needs nothing: save today's raw day to the bucket
# so the day is never a gap; the next complete run builds silver for it (oldest day first).
if [ "${1:-}" = "--collect-only" ]; then
    step push uv run python -m secop_ledger.storage push
    stop_run 6  # healthchecks shows the day as not complete; the pull alert already said why
fi
step silver uv run python -m secop_ledger.silver.build
step changes uv run python -m secop_ledger.silver.changes
step dbt uv run dbt build --project-dir dbt --profiles-dir dbt

# Data checks send their own notification (silent push if all OK). 5 = a FAIL check.
echo "::group::checks"
run uv run python -m secop_ledger.monitor.checks
checks_code=$?
echo "::endgroup::"
if [ "$checks_code" -ne 0 ] && [ "$checks_code" -ne 5 ]; then
    # The checks themselves crashed: nobody else would say it.
    run uv run python -m secop_ledger.monitor.notify --step checks --exit-code "$checks_code" --log "$log"
    stop_run "$checks_code"
fi

step push uv run python -m secop_ledger.storage push
step retention uv run python -m secop_ledger.storage retention --local --bucket --apply

stop_run "$checks_code"
