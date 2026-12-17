#!/usr/bin/env bash
# Times one large catch-up batch: 1 cold run (after a restart of the Spark container) and 3 warm runs.
#   bash tools/run_catchup.sh LABEL FOLDER      e.g.  bash tools/run_catchup.sh before landing_rb1
# Every run is a new job process with a new throwaway database and checkpoint, and takes all files in FOLDER
# as one batch. FOLDER is copied, not changed. Output: evidence/routing/catchup_<LABEL>_<UTC>.txt and the
# CPU and memory samples as .csv. Stop any running job first.
set -uo pipefail
cd "$(dirname "$0")/.."; export PYTHONDONTWRITEBYTECODE=1
LABEL=$1 FOLDER=$2 DB=kloudkart_catchup_$$ TS=$(date -u +%Y%m%dT%H%M%SZ); BOX=/tmp/$DB; OUT=evidence/routing/catchup_${LABEL}_$TS
SPARK=kloudkart-live-05b-spark-1 DBC=kloudkart_analytics; PHASE=$(mktemp) LOG=$(mktemp); mkdir -p evidence/routing
sql()   { docker compose exec -T db psql -U kloudkart -d $DB -v ON_ERROR_STOP=1 -qAt "$@"; }
admin() { docker compose exec -T db psql -U kloudkart -d kloudkart -v ON_ERROR_STOP=1 -q "$@" < /dev/null; }
box()   { docker compose exec -T -e PGDATABASE=$DB -e LANDING_DIR=$BOX/landing -e CHECKPOINT_DIR=$BOX/ck$N spark "$@"; }
cleanup() { rm -f "$PHASE" "$LOG"; docker compose exec -T spark bash -c "rm -rf '$BOX'" < /dev/null; admin -c "DROP DATABASE IF EXISTS $DB WITH (FORCE)"; }
trap cleanup EXIT

run() {
    docker compose exec -T spark pgrep -f '[s]tream_events.py' < /dev/null > /dev/null && { echo "a job is running; stop it first"; return 1; }
    echo "$LABEL, $(date -u +%FT%TZ): $(ls "$FOLDER" | wc -l) files, $(cat "$FOLDER"/*.csv | wc -l) lines, $(du -cb "$FOLDER"/*.csv | tail -1 | cut -f1) bytes, as one batch"
    docker inspect $SPARK $DBC --format '{{.Name}} cpus={{.HostConfig.NanoCpus}}e-9 memory={{.HostConfig.Memory}} bytes (0 = no limit)'
    docker compose restart spark > /dev/null 2>&1; N=0; box mkdir -p $BOX/landing < /dev/null
    tar --format=posix -C "$FOLDER" -cf - . | box tar -C $BOX/landing -xf -
    echo setup > "$PHASE"; python3 tools/sample_stats.py "$PHASE" $OUT.csv $SPARK $DBC & local sampler=$!
    for N in 1 2 3 4; do
        admin -c "SET client_min_messages = warning" -c "DROP DATABASE IF EXISTS $DB" -c "CREATE DATABASE $DB"; for f in sql/0*.sql; do sql -f - < "$f"; done
        local name=warm_$((N - 1)); [ $N = 1 ] && name=cold
        echo $name > "$PHASE"; box spark-submit /opt/kloudkart/jobs/stream_events.py --once > "$LOG" 2>&1 < /dev/null; local rc=$?
        echo setup > "$PHASE"; echo "$name: exit=$rc $(grep '^batch 0' "$LOG")"
        python3 -I tools/oracle.py "$FOLDER" --lines | box python3 /opt/kloudkart/jobs/reconcile.py | grep -E 'DIFF|RESULT' | sed 's/^/  reconcile /'
    done
    rm "$PHASE"; wait $sampler
    python3 - $OUT.csv <<'PY'
import csv, statistics as s, sys
from collections import defaultdict
d = defaultdict(list)
for r in csv.DictReader(open(sys.argv[1])):
    if r["phase"] != "setup": d[r["phase"], r["container"]].append((float(r["cpu_percent"]), float(r["memory_mib"])))
print("CPU (100% = one core) and memory (MiB) over the whole run, job start-up included, about one sample a second")
for (phase, c), v in d.items():
    cpu, mem = zip(*v); print(f"  {phase:7s} {c:28s} samples={len(v):3d} cpu median={s.median(cpu):6.1f} max={max(cpu):6.1f}  memory median={s.median(mem):7.1f} max={max(mem):7.1f}")
PY
}
run 2>&1 | tee $OUT.txt
