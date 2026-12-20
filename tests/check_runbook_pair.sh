#!/usr/bin/env bash
# Run from the checkout with both retained 78 rows/s pairs idle and db and spark up.
set -euo pipefail
cd "$(dirname "$0")/.."
readonly rate=78 # rows/s of the retained load pairs
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT

extract_block() {
    awk -v label="$1" '
        /^```bash$/ { inside=1; next }
        /^```$/ { inside=0; emit=0 }
        inside && $0 == "# " label { emit=1; count++ }
        emit { print }
        END { if (count != 1) exit 1 }
    ' runbook.md > "$scratch/$1"
    bash -n "$scratch/$1"
}

for label in A1 P0 P2; do
    extract_block "$label"
done

source "$scratch/A1"
LOGS=$scratch
for engine in spark single; do
    export LANDING_DIR="./landing_load_${engine}_${rate}"
    export PGDATABASE="kloudkart_load_${engine}_${rate}"
    echo "Checking $LANDING_DIR against $PGDATABASE"
    actual=$(db -XqAt -c 'SELECT current_database()')
    [[ "$actual" == "$PGDATABASE" ]] || { echo "Unexpected database $actual"; exit 1; }
    source "$scratch/P0"
    count=$(wc -l < "$CUTOFF")
    [[ "$count" == 191 ]] || { echo "Expected 191 files, found $count"; exit 1; }
    source "$scratch/P2"
    echo "PASS $PGDATABASE"
done
echo "RESULT: PASS"
