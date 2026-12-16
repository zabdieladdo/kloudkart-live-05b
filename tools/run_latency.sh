#!/usr/bin/env bash
# Landed-to-queryable measurement in a fresh landing folder, database and checkpoint. Takes about 8 minutes.
# Usage, from anywhere on the host:  bash tools/run_latency.sh lat1
# Creates landing_<name> and kloudkart_<name> and keeps them; refuses to run if either exists. The overrides
# are passed as environment variables, so .env, landing/ and the kloudkart database are not touched.
# The Spark container is put back on its defaults at the end. Output: evidence/latency/*_<UTC>.*
set -uo pipefail
cd "$(dirname "$0")/.."
NAME=${1:?give the pair a name, such as lat1}
export LANDING_DIR=./landing_$NAME PGDATABASE=kloudkart_$NAME PYTHONDONTWRITEBYTECODE=1
TS=$(date -u +%Y%m%dT%H%M%SZ); E=evidence/latency; PHASE=$(mktemp); ERR=$(mktemp)
SPARK=kloudkart-live-05b-spark-1; DBC=kloudkart_analytics
mkdir -p $E

now()   { date -u +%FT%T.%3NZ; }
admin() { docker compose exec -T db psql -U kloudkart -d kloudkart -v ON_ERROR_STOP=1 -qAt "$@" < /dev/null; }
sql()   { docker compose exec -T db psql -U kloudkart -d "$PGDATABASE" -v ON_ERROR_STOP=1 -qAt "$@"; }
inlog() { docker compose exec -T spark grep -q "$1" /tmp/job.log < /dev/null 2> /dev/null; }
phase() { echo "$1" > "$PHASE"; echo "$(now) $1"; }
probe() { docker compose run --rm -T --no-deps --user "$(id -u):$(id -g)" --entrypoint python3 spark - "$@" < tools/latency_probe.py 2> "$ERR" |
          if [ -s $E/canaries_$TS.csv ]; then tail -n +2; else cat; fi >> $E/canaries_$TS.csv
          local rc=${PIPESTATUS[0]}; grep -E "run [0-9]+:|Error|error" "$ERR" | sed 's/^/  /'; [ "$rc" = 0 ] || echo "  PROBE FAILED ($rc)"; }
restore() { rm -f "$PHASE" "$ERR"; env -u LANDING_DIR -u PGDATABASE docker compose up -d --no-deps spark 2>&1 | tail -1; }

run() {
    [ ! -e "landing_$NAME" ] && [ -z "$(admin -c "SELECT 1 FROM pg_database WHERE datname = '$PGDATABASE'")" ] ||
        { echo "landing_$NAME or $PGDATABASE already exists; use a new name"; return 1; }
    trap restore EXIT
    mkdir "landing_$NAME"; admin -c "CREATE DATABASE $PGDATABASE"
    for f in sql/001_schema.sql sql/002_product_category.sql sql/003_staging.sql; do sql -f - < $f; done
    docker compose up -d --no-deps spark 2>&1 | tail -1
    echo "host: $(nproc) CPUs, $(free -g | awk '/Mem/ {print $2}') GiB, $(uname -r)"
    docker inspect $SPARK $DBC --format '{{.Name}} image={{.Config.Image}} cpus={{.HostConfig.NanoCpus}}e-9 (0 = no limit) memory={{.HostConfig.Memory}} bytes (0 = no limit)'
    docker compose exec -T spark bash -c 'echo "spark container: PGDATABASE=$PGDATABASE, files in landing=$(ls $LANDING_DIR | wc -l), checkpoints: $(ls $CHECKPOINT_DIR | xargs)"' < /dev/null

    phase job_start; python3 tools/sample_stats.py "$PHASE" $E/stats_$TS.csv $SPARK $DBC & local sampler=$!
    docker compose exec -d spark bash -c 'spark-submit /opt/kloudkart/jobs/stream_events.py --trigger-seconds 5 > /tmp/job.log 2>&1; echo "exit=$?" >> /tmp/job.log'
    until inlog "^started:"; do sleep 0.2; done; echo "$(now) job reports started"
    phase cold;      probe --case cold --rows 20 --first-seq 900001
    phase settle;    sleep 15
    # Offsets step by 31 or 32 s, so the landings cover the 5 s trigger cycle instead of hitting one point of it.
    phase warm_20;   probe --case warm_20 --rows 20 --first-seq 900011 --offsets 0.5,31.5,62.5,93.5,124.5
    phase warm_500;  probe --case warm_500 --rows 500 --first-seq 900021 --offsets 0.5,32.2,63.8
    phase settle;    sleep 10
    phase load_20
    python3 event_generator.py --cohort cohort_1 --out "./landing_$NAME" --minutes 3 < /dev/null > $E/feed_$TS.txt 2>&1 & local feed=$!
    probe --case load_20 --rows 20 --first-seq 900031 --offsets 10.5,42.5,74.5,106.5,138.5
    wait $feed; echo "$(now) feed ended, exit $?: $(grep 'written' $E/feed_$TS.txt)"
    local landed; landed=$(cat landing_$NAME/*.csv | wc -l)
    for _ in $(seq 60); do [ "$(sql -c 'SELECT sum(lines) FROM processed_batches' < /dev/null)" = "$landed" ] && break; sleep 1; done
    phase end; sleep 2; rm "$PHASE"; wait $sampler

    docker compose exec -T spark pkill -TERM -f '^python3 .*stream_events.py' < /dev/null
    for _ in $(seq 60); do inlog "^exit=" && break; sleep 0.5; done
    docker compose exec -T spark cat /tmp/job.log < /dev/null | grep -v " INFO " > $E/job_$TS.log; echo "job $(tail -1 $E/job_$TS.log)"
    { echo "source_file,batch_id"; sql -c "SELECT source_file || ',' || min(batch_id) FROM raw_events GROUP BY source_file ORDER BY 1" < /dev/null; } > $E/batches_$TS.csv

    echo "== reconcile"; python3 -I tools/oracle.py "landing_$NAME" --lines | docker compose exec -T spark python3 /opt/kloudkart/jobs/reconcile.py | grep -E "DIFF|inserted|lines:|RESULT"
    python3 tools/latency_summary.py $E "$TS"
}
run 2>&1 | tee $E/summary_$TS.txt
exit "${PIPESTATUS[0]}"
