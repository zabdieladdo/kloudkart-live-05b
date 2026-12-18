#!/usr/bin/env bash
# Landed-to-queryable measurement in a fresh landing folder, database and checkpoint. Takes about 8 minutes.
# Usage, from anywhere on the host:  bash tools/run_latency.sh lat1
# Creates landing_<name> and kloudkart_<name> and keeps them; refuses to run if either exists. The overrides
# are passed as environment variables, so .env, landing/ and the kloudkart database are not touched.
# The Spark container is put back on its defaults at the end. Output: evidence/latency/*_<UTC>.*
set -euo pipefail
cd "$(dirname "$0")/.."
source tools/benchmark_common.sh
[[ $# == 1 && ${1:-} =~ ^[a-z][a-z0-9_]{0,39}$ ]] ||
    { echo "Usage: bash tools/run_latency.sh NEW_LOWERCASE_NAME" >&2; exit 2; }
NAME=${1:?give the pair a name, such as lat1}
export LANDING_DIR=./landing_$NAME PGDATABASE=kloudkart_$NAME PYTHONDONTWRITEBYTECODE=1
TS=$(date -u +%Y%m%dT%H%M%SZ); E=evidence/latency; PHASE=$(mktemp); probe_errors=$(mktemp)

mkdir -p $E

now()   { date -u +%FT%T.%3NZ; }
phase() { echo "$1" > "$PHASE"; echo "$(now) $1"; }
probe() {
    local rc=0
    docker compose run --rm -T --no-deps --user "$(id -u):$(id -g)" --entrypoint python3 spark - "$@" < tools/latency_probe.py 2> "$probe_errors" |
        if [ -s "$E/canaries_$TS.csv" ]; then tail -n +2; else cat; fi >> "$E/canaries_$TS.csv" || rc=$?
    cat "$probe_errors" >&2
    return "$rc"
}

run() {
    prepare_pair
    echo "host: $(nproc) CPUs, $(free -g | awk '/Mem/ {print $2}') GiB, $(uname -r)"
    docker inspect $SPARK $DBC --format '{{.Name}} image={{.Config.Image}} cpus={{.HostConfig.NanoCpus}}e-9 (0 = no limit) memory={{.HostConfig.Memory}} bytes (0 = no limit)'
    docker compose exec -T spark bash -c 'echo "spark container: PGDATABASE=$PGDATABASE, files in landing=$(ls $LANDING_DIR | wc -l), checkpoints: $(ls $CHECKPOINT_DIR | xargs)"' < /dev/null

    phase job_start; python3 tools/sample_stats.py "$PHASE" $E/stats_$TS.csv $SPARK $DBC & local sampler=$!
    docker compose exec -d spark bash -c 'spark-submit /opt/kloudkart/jobs/stream_events.py --trigger-seconds 5 > /tmp/job.log 2>&1; echo "exit=$?" >> /tmp/job.log'
    wait_for_writer startup
    echo "$(now) job reports started"
    phase cold;      probe --case cold --rows 20 --first-seq 900001
    phase settle;    sleep 15
    # Offsets step by 31 or 32 s, so the landings cover the 5 s trigger cycle instead of hitting one point of it.
    phase warm_20;   probe --case warm_20 --rows 20 --first-seq 900011 --offsets 0.5,31.5,62.5,93.5,124.5
    phase warm_500;  probe --case warm_500 --rows 500 --first-seq 900021 --offsets 0.5,32.2,63.8
    phase settle;    sleep 10
    phase load_20
    python3 event_generator.py --cohort "$BENCH_COHORT" --out "./landing_$NAME" --minutes 3 < /dev/null > $E/feed_$TS.txt 2>&1 & local feed=$!
    probe --case load_20 --rows 20 --first-seq 900031 --offsets 10.5,42.5,74.5,106.5,138.5
    wait $feed; echo "$(now) feed ended, exit $?: $(grep 'written' $E/feed_$TS.txt)"
    local landed; landed=$(cat landing_$NAME/*.csv | wc -l)
    wait_for_drain "$landed" "SELECT sum(lines) FROM processed_batches" 120
    phase end; sleep 2; rm "$PHASE"; wait $sampler

    docker compose exec -T spark pkill -TERM -f '^python3 .*stream_events.py' < /dev/null
    wait_for_writer shutdown
    docker compose exec -T spark cat /tmp/job.log < /dev/null | grep -v " INFO " > $E/job_$TS.log; echo "job $(tail -1 $E/job_$TS.log)"
    { echo "source_file,batch_id"; sql -c "SELECT source_file || ',' || min(batch_id) FROM raw_events GROUP BY source_file ORDER BY 1" < /dev/null; } > $E/batches_$TS.csv

    echo "== reconcile"; python3 -I tools/oracle.py "landing_$NAME" --lines | docker compose exec -T spark python3 /opt/kloudkart/jobs/reconcile.py | grep -E "DIFF|inserted|lines:|RESULT"
    python3 tools/latency_summary.py $E "$TS"
}
run 2>&1 | tee $E/summary_$TS.txt
exit "${PIPESTATUS[0]}"
