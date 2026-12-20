#!/usr/bin/env bash
# From the repository root with db, spark and Mailpit running:
# bash tests/check_completed_alert.sh
# Synthetic ledger timestamps exercise the monitor, not Spark throughput.
set -euo pipefail
cd "$(dirname "$0")/.."
readonly database="kk_alert_test_$(date -u +%Y%m%d_%H%M%S)"
readonly scratch="/tmp/$database"
readonly role=kloudkart
readonly smtp_host=mailpit
readonly smtp_port=1025
readonly alert_to=oncall@kloudkart.example
admin() { docker compose exec -T db psql -XqAt -v ON_ERROR_STOP=1 -U "$role" -d kloudkart "$@"; }
query() { docker compose exec -T db psql -XqAt -v ON_ERROR_STOP=1 -U "$role" -d "$database" "$@"; }
spark() { docker compose exec -T -e PGDATABASE="$database" -e LANDING_DIR="$scratch" -e SMTP_HOST="$smtp_host" -e SMTP_PORT="$smtp_port" -e ALERT_TO="$alert_to" spark "$@"; }
cleanup() {
    spark rm -rf -- "$scratch" || echo "Check leftover scratch folder $scratch" >&2
    admin -c "DROP DATABASE $database" || echo "Check leftover database $database" >&2
}
poll() {
    local output
    output=$(spark python3 "$scratch/check.py" --once --state "$scratch/state.json" --fire-above 30 --clear-at 15 --clear-checks 2)
    printf '%s\n' "$output"
    if [[ "$output" == *"CHECK FAILED"* || "$output" == *"cannot read"* || "$output" != *"$1"* ]]; then
        echo "Expected $1" >&2
        return 1
    fi
}
echo "Synthetic completed-file test, Mailpit subject contains $database"
admin -c "CREATE DATABASE $database"
trap cleanup EXIT
spark mkdir "$scratch"
spark sh -c 'cat > "$LANDING_DIR/check.py"' < tools/freshness_check.py
query -c 'CREATE TABLE ingested_files (source_file text PRIMARY KEY, landed_at timestamptz, ingested_at timestamptz)'
spark sh -c 'echo sample > "$LANDING_DIR/probe.csv"'
poll "waiting=1 completed_max=0.000s alert=off"
# Simulate a file that completed late between polls. Both timestamps are synthetic.
query -c "INSERT INTO ingested_files VALUES ('probe.csv', now() - interval '35 seconds', now())"
poll "FIRED, email sent"
poll "clear_checks=1/2"
poll "CLEARED, email sent"
poll "waiting=0 completed_max=0.000s alert=off"
echo "PASS: check http://localhost:8025 for FIRING and CLEARED containing $database"
