#!/usr/bin/env bash
# One load-test step: 3 minutes of feed at a given rate, into an empty folder, a fresh database and a fresh job.
#   bash tools/run_load.sh ENGINE RATE      ENGINE: spark or single (tools/single_process_ingest.py); RATE: rows a second
# Creates and keeps landing_load_<engine>_<rate> and kloudkart_load_<engine>_<rate>. Both engines run in the same
# Spark container, limits as supplied. Ten canaries of 20 rows land 16 s apart, so they cover the 5 s trigger cycle.
# Output: evidence/load/<engine>_<rate>_<UTC>.* ; tools/load_summary.py turns it into the figures.
set -euo pipefail
cd "$(dirname "$0")/.."
source tools/benchmark_common.sh
[[ $# == 2 && ${1:-} =~ ^(spark|single)$ && ${2:-} =~ ^[1-9][0-9]{0,8}$ ]] ||
    { echo "Usage: bash tools/run_load.sh spark|single POSITIVE_RATE" >&2; exit 2; }
ENGINE=$1 RATE=$2 NAME=load_${1}_$2
export LANDING_DIR=./landing_$NAME PGDATABASE=kloudkart_$NAME PYTHONDONTWRITEBYTECODE=1
TS=$(date -u +%Y%m%dT%H%M%SZ); E=evidence/load; OUT=$E/${ENGINE}_${RATE}_$TS; PHASE=$(mktemp); MINUTES=3
mkdir -p $E

now()   { date -u +%FT%T.%3NZ; }
files() { find "landing_$NAME" -name '*.csv' | wc -l; }
done_files() { sql -c "SELECT count(*) FROM ingested_files" < /dev/null; }

run() {
    prepare_pair
    echo "step: engine=$ENGINE asked=$RATE rows/s minutes=$MINUTES"
    docker inspect $SPARK $DBC --format '{{.Name}} cpus={{.HostConfig.NanoCpus}}e-9 memory={{.HostConfig.Memory}} bytes (0 = no limit)'
    local start pattern
    if [ "$ENGINE" = spark ]; then
        start="spark-submit /opt/kloudkart/jobs/stream_events.py --trigger-seconds 5"; pattern='^python3 .*stream_events.py'
    else
        docker compose exec -T spark bash -c 'cat > /tmp/single_process_ingest.py' < tools/single_process_ingest.py
        start="python3 /tmp/single_process_ingest.py --trigger-seconds 5"; pattern='^python3 .*single_process_ingest.py'
    fi
    echo start > "$PHASE"; python3 tools/sample_stats.py "$PHASE" $OUT.stats.csv $SPARK $DBC & local sampler=$!
    docker compose exec -d spark bash -c "$start > /tmp/job.log 2>&1; echo \"exit=\$?\" >> /tmp/job.log"
    wait_for_writer startup
    echo "$(now) job reports started"

    echo load > "$PHASE"; echo "feed_start=$(date +%s.%3N)"
    python3 event_generator.py --cohort "$BENCH_COHORT" --out "./landing_$NAME" --minutes $MINUTES --rate "$RATE" < /dev/null > $OUT.feed.txt 2>&1 & local feed=$!
    docker compose run --rm -T --no-deps --user "$(id -u):$(id -g)" --entrypoint python3 spark - --case "${ENGINE}_$RATE" --rows 20 --first-seq 900001 \
        --offsets 10.5,26.5,42.5,58.5,74.5,90.5,106.5,122.5,138.5,154.5 < tools/latency_probe.py > $OUT.canaries.csv 2> $OUT.probe.txt & local probe=$!
    wait $feed; echo "feed_end=$(date +%s.%3N)"
    local landed_count ingested_count
    landed_count=$(files)
    ingested_count=$(done_files)
    echo "files_landed_at_feed_end=$landed_count"
    echo "files_ingested_at_feed_end=$ingested_count"
    echo drain > "$PHASE"
    local probe_status=0
    wait "$probe" || probe_status=$?
    echo "probe_exit=$probe_status"
    check_probe_result "$probe_status" "$OUT.probe.txt"
    wait_for_drain "$(files)" "SELECT count(*) FROM ingested_files" 600
    echo "files_landed=$(files)"; echo "files_ingested_after_drain=$(done_files)"; echo "drained_at=$(date +%s.%3N)"
    rm "$PHASE"; wait $sampler

    docker compose exec -T spark pkill -TERM -f "$pattern" < /dev/null
    wait_for_writer shutdown
    docker compose exec -T spark cat /tmp/job.log < /dev/null | grep -v " INFO " > $OUT.job.log; echo "job $(tail -1 $OUT.job.log)"
    { echo "source_file,lines,landed_epoch,ingested_epoch,batch_id"
      sql -c "SELECT concat_ws(',', source_file, lines, extract(epoch FROM landed_at), extract(epoch FROM ingested_at), batch_id) FROM ingested_files ORDER BY landed_at" < /dev/null; } > $OUT.files.csv
    echo "== reconcile"; python3 -I tools/oracle.py "landing_$NAME" --lines | docker compose exec -T spark python3 /opt/kloudkart/jobs/reconcile.py | grep -E "DIFF|inserted|lines:|RESULT"
}
run 2>&1 | tee $OUT.txt
python3 tools/load_summary.py $OUT | tee -a $OUT.txt
