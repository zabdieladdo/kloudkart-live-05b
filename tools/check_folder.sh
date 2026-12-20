#!/usr/bin/env bash
# Final check of one landing folder in a throwaway database and checkpoint: the job takes every file as one
# batch, then jobs/reconcile.py compares the tables with tools/oracle.py, in full and with --final-state.
# The folder is copied, not changed. Stop any running job first.
#   bash tools/check_folder.sh landing_rb1        Output: evidence/pipeline/final_check_<folder>_<UTC>.txt
set -uo pipefail
cd "$(dirname "$0")/.."; export PYTHONDONTWRITEBYTECODE=1
FOLDER=$1 DB=kloudkart_check_$$ BOX=/tmp/kloudkart_check_$$ OUT=evidence/pipeline/final_check_${1##*/}_$(date -u +%Y%m%dT%H%M%SZ).txt
sql() { docker compose exec -T db psql -U kloudkart -d $DB -v ON_ERROR_STOP=1 -qAt "$@"; }
admin() { docker compose exec -T db psql -U kloudkart -d kloudkart -v ON_ERROR_STOP=1 -q "$@" < /dev/null; }
box() { docker compose exec -T -e PGDATABASE=$DB -e LANDING_DIR=$BOX/landing -e CHECKPOINT_DIR=$BOX/ck spark "$@"; }
trap 'docker compose exec -T spark rm -rf "$BOX" < /dev/null; admin -c "DROP DATABASE IF EXISTS $DB WITH (FORCE)"' EXIT
run() {
    echo "$(date -u +%FT%TZ) $FOLDER: $(ls "$FOLDER" | wc -l) files, $(cat "$FOLDER"/*.csv | wc -l) lines"
    box mkdir -p $BOX/landing < /dev/null; tar --format=posix -C "$FOLDER" -cf - . | box tar -C $BOX/landing -xf -
    admin -c "CREATE DATABASE $DB"; for f in sql/0*.sql; do sql -f - < "$f"; done
    box spark-submit /opt/kloudkart/jobs/stream_events.py --once 2>&1 < /dev/null | grep -E '^batch|Error'
    echo "== outcomes, oracle | database"
    local A=$(mktemp) B=$(mktemp)
    python3 -I tools/oracle.py "$FOLDER" --lines | python3 -c "import csv, sys, collections
for o, n in sorted(collections.Counter(r['outcome'] for r in csv.DictReader(sys.stdin)).items()): print(f'{o} {n}')" > $A
    { sql -c "SELECT 'inserted ' || count(*) FROM raw_events" -c "SELECT reason || ' ' || count(*) FROM quarantine_events GROUP BY reason ORDER BY reason" \
          -c "SELECT 'purchase events stored ' || count(*) FROM raw_events WHERE event_type = 'purchase'" \
          -c "SELECT 'events with an extra value ' || count(*) FROM raw_events WHERE extra_value IS NOT NULL" < /dev/null; } > $B
    paste $A $B; rm -f $A $B
    echo "== reconcile"; python3 -I tools/oracle.py "$FOLDER" --lines | box python3 /opt/kloudkart/jobs/reconcile.py | grep -E 'DIFF|OK|RESULT'
    echo "== reconcile --final-state"; python3 -I tools/oracle.py "$FOLDER" --lines | box python3 /opt/kloudkart/jobs/reconcile.py --final-state | grep -E 'DIFF|RESULT'
}
run 2>&1 | tee "$OUT"
