#!/usr/bin/env bash
# Queue-swap proofs for decisions/ADR-005-queue-swap.md. Each step writes evidence/kafka/<step>_<UTC>.txt with the
# UTC time, the commands, the data size and a docker stats snapshot. Run one step at a time, from any folder:
#   bash tools/kafka_proofs.sh <step> [arguments]
# Needs: the stack up (docker compose up -d), the broker (docker compose --profile kafka up -d --no-deps redpanda),
# the topic (rpk topic create shopper-events -p 3), and .venv with requirements-kafka.txt for the generator.
# Never touches landing/, existing landing_* folders, existing databases or existing checkpoints.
set -euo pipefail

readonly ROOT=$(cd "$(dirname "$0")/.." && pwd)
cd "$ROOT"
readonly OUT_DIR=evidence/kafka
readonly SRC=landing_kafka_src                      # made by the generator in folder mode (PLAN_KAFKA D5)
readonly REF=landing_kafka_ref                      # the replayed window files, for the folder reference (D6)
readonly TOPIC=${KAFKA_TOPIC:-shopper-events}
readonly REF_DB=kloudkart_kafka_ref
readonly KAFKA_DB=kloudkart_kafka
readonly BOX=/tmp/kloudkart_kafka_ref_$(date -u +%Y%m%dT%H%M%SZ)   # new container-side copy of $REF; nothing is deleted
readonly SCRATCH=${KAFKA_SCRATCH:-/tmp/kloudkart_kafka_scratch}   # consumed messages: not tracked
readonly PY=.venv/bin/python
readonly CK=/opt/kloudkart/checkpoints
readonly JOB_LOGS=$OUT_DIR
export PYTHONDONTWRITEBYTECODE=1

mkdir -p "$OUT_DIR" "$SCRATCH" "$JOB_LOGS"

compose() { docker compose --profile kafka "$@"; }
rpk() { compose exec -T redpanda rpk "$@"; }
admin() { docker compose exec -T db psql -U kloudkart -d kloudkart -v ON_ERROR_STOP=1 -q "$@" < /dev/null; }
sql() {
    local db=$1
    shift
    docker compose exec -T db psql -U kloudkart -d "$db" -v ON_ERROR_STOP=1 -qAt "$@"
}
stamp() { date -u +%Y%m%dT%H%M%SZ; }
stats() {
    echo "## docker stats --no-stream at $(date -u +%FT%TZ)"
    docker stats --no-stream --format 'table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}'
}
begin() {
    local file="$OUT_DIR/$1_$(stamp).txt"
    exec > >(tee "$file") 2>&1
    echo "# $1, started $(date -u +%FT%TZ)"
    echo "# command: bash tools/kafka_proofs.sh $INVOCATION"
    echo "# evidence file: $file"
}
show() {
    echo "\$ $*"
    "$@"
}

# Per-partition log start and high watermark, as "partition start end" lines.
offsets() {
    rpk topic describe "$1" -p | awk 'NR > 1 && $1 ~ /^[0-9]+$/ { print $1, $(NF-1), $NF }'
}

# Consumes [start, end) of every partition in an offsets file into one record per line:
# partition offset timestamp_ms timestamp_type key_base64 batch_file value_base64, separated by tabs
consume_range() {
    local topic=$1 before=$2 after=$3 out=$4
    : > "$out"
    join "$before" "$after" | while read -r part _ start _ end; do
        if ((end > start)); then
            rpk topic consume "$topic" -p "$part" -o "$start:$end" -n "$((end - start))" \
                -f '%p\t%o\t%d\t%a{timestamp-type}\t%k{base64}\t%h{%v}\t%v{base64}\n' < /dev/null >> "$out"
        fi
    done
}

new_db() {
    local db=$1
    if [[ -n $(admin -XAt -c "SELECT 1 FROM pg_database WHERE datname = '$db'") ]]; then
        echo "database $db already exists: refusing to touch it" >&2
        return 1
    fi
    admin -c "CREATE DATABASE $db"
    local f
    for f in sql/0*.sql; do sql "$db" -f - < "$f" > /dev/null; done
    echo "created $db and applied: $(ls sql/0*.sql | tr '\n' ' ')"
}

# Every line of the window files minus a first line that starts with event_id, against the consumed values.
byte_check() {
    local folder=$1 consumed=$2
    python3 -I - "$folder" "$consumed" <<'PYTHON'
import base64, collections, subprocess, sys
from pathlib import Path

folder, consumed = Path(sys.argv[1]), Path(sys.argv[2])
records = [line.split("\t") for line in consumed.read_text().splitlines()]
values = collections.Counter(base64.b64decode(r[-1]) for r in records)
files = sorted({r[5] for r in records})
expected, headers, cr = collections.Counter(), 0, 0
for name in files:
    lines = (folder / name).read_bytes().split(b"\n")
    if lines and lines[-1] == b"":
        lines.pop()
    if lines and lines[0].startswith(b"event_id,"):
        lines, headers = lines[1:], headers + 1
    cr += sum(line.endswith(b"\r") for line in lines)
    # a CRLF line ending is "\r\n"; the producer publishes the line without its ending
    expected.update(line.removesuffix(b"\r") for line in lines)
print(f"window files named by the batch_file header: {len(files)}, first {files[0]}, last {files[-1]}")
print(f"first-line headers dropped: {headers}; lines with a CRLF ending (compared without it): {cr}")
print(f"lines in the window files (minus first-line headers): {sum(expected.values())}")
print(f"messages consumed: {sum(values.values())}")
missing, extra = expected - values, values - expected
print(f"lines with no identical message: {sum(missing.values())}; messages with no identical line: {sum(extra.values())}")
def ck(counter):
    blob = b"".join(sorted(k + b"\n" for k in counter.elements()))
    return subprocess.run(["cksum"], input=blob, capture_output=True).stdout.decode().strip()
print(f"cksum of sorted window lines:     {ck(expected)}")
print(f"cksum of sorted consumed values:  {ck(values)}")
print("BYTE CHECK: " + ("PASS" if not missing and not extra else "FAIL"))
PYTHON
}

step_k1_publish() {
    local label=${1:-k1}
    begin "${label}_publish" "$@"
    echo "## source folder $SRC: $(ls "$SRC" | wc -l) files, $(cat "$SRC"/*.csv | wc -l) lines"
    local before=$SCRATCH/${label}_before.txt after=$SCRATCH/${label}_after.txt msgs=$SCRATCH/${label}_messages.txt
    offsets "$TOPIC" > "$before"
    echo "## offsets before (partition log_start high_watermark)"
    cat "$before"
    show "$PY" event_generator.py --cohort cohort_1 --replay "./$SRC" --sink kafka --topic "$TOPIC"
    offsets "$TOPIC" > "$after"
    echo "## offsets after"
    cat "$after"
    echo "## published per partition (high watermark after minus before)"
    join "$before" "$after" | awk '{ n = $5 - $3; total += n; print "partition " $1 ": " $3 " to " $5 ", " n " messages" }
        END { print "sum of (end minus start): " total }'
    consume_range "$TOPIC" "$before" "$after" "$msgs"
    echo "## consumed into $msgs (outside tracked folders): $(wc -l < "$msgs") records"
    echo "## timestamp types seen (0 = producer CreateTime, 1 = broker LogAppendTime)"
    awk -F '\t' '{ print $4 }' "$msgs" | sort | uniq -c
    byte_check "$SRC" "$msgs"
    stats
}

step_k0() {
    begin k0_folder_reference "$@"
    local msgs=$SCRATCH/k1_messages.txt
    test -s "$msgs" || { echo "run k1-publish first" >&2; return 1; }
    test ! -e "$REF" || { echo "$REF exists: refusing to overwrite it" >&2; return 1; }
    mkdir "$REF"
    awk -F '\t' '{ print $6 }' "$msgs" | sort -u | while read -r name; do cp -p "$SRC/$name" "$REF/"; done
    echo "## $REF: $(ls "$REF" | wc -l) files, $(cat "$REF"/*.csv | wc -l) lines (copied with cp -p from $SRC)"
    new_db "$REF_DB"
    docker compose exec -T spark mkdir -p "$BOX/landing" < /dev/null
    tar --format=posix -C "$REF" -cf - . | docker compose exec -T spark tar -C "$BOX/landing" -xf -
    local box=(docker compose exec -T -e "PGDATABASE=$REF_DB" -e "LANDING_DIR=$BOX/landing" spark)
    echo "\$ PGDATABASE=$REF_DB LANDING_DIR=$BOX/landing spark-submit /opt/kloudkart/jobs/stream_events.py --once"
    "${box[@]}" spark-submit /opt/kloudkart/jobs/stream_events.py --once < /dev/null > "$JOB_LOGS/k0_job_$(stamp).log" 2>&1
    grep -E '^(started|batch|stopped)|Error|Exception' "$JOB_LOGS"/k0_job_*.log
    echo "## reconcile (oracle on $REF against $REF_DB)"
    python3 -I tools/oracle.py "$REF" --lines | "${box[@]}" python3 /opt/kloudkart/jobs/reconcile.py ||
        echo "reconcile exit=$?"
    echo "## reconcile --final-state"
    python3 -I tools/oracle.py "$REF" --lines |
        "${box[@]}" python3 /opt/kloudkart/jobs/reconcile.py --final-state || echo "reconcile exit=$?"
    stats
}

# ---------------------------------------------------------------- the Kafka job

spark_jobs() { docker compose exec -T spark pgrep -af '[S]parkSubmit' < /dev/null || true; }

# Starts the Kafka job in the background for a database; extra arguments go to the job. Prints the log path.
job_start() {
    local db=$1
    shift
    if [[ -n $(spark_jobs) ]]; then
        echo "a Spark job is already running: not starting a second one" >&2
        spark_jobs >&2
        return 1
    fi
    local log=$JOB_LOGS/kafka_job_${db}_$(stamp).log
    nohup docker compose exec -T -e "PGDATABASE=$db" spark bash -c \
        'spark-submit /opt/kloudkart/jobs/stream_events_kafka.py "$@"; echo "exit=$?"' _ "$@" \
        > "$log" 2>&1 < /dev/null &
    local i
    for i in {1..60}; do
        grep -q '^started:' "$log" && break
        sleep 1
    done
    grep '^started:' "$log" >&2 || { echo "job did not start, see $log" >&2; return 1; }
    echo "$log"
}

# SIGTERM to the Python driver: the job finishes the batch in progress, then stops (stream_events.run_until_stopped).
job_stop() {
    docker compose exec -T spark pkill -TERM -f '^python3 .*[s]tream_events_kafka.py' < /dev/null || true
    local i
    for i in {1..120}; do
        [[ -z $(spark_jobs) ]] && { echo "job stopped at $(date -u +%FT%TZ)"; return 0; }
        sleep 1
    done
    echo "job did not stop within 120 s" >&2
    return 1
}

query_id_of() { sed -n 's/^started:.* query_id=\([^ ]*\) .*/\1/p' "$1" | tail -1; }

# Waits until the query has accounted for n lines in processed_batches, or the timeout passes.
wait_lines() {
    local db=$1 query=$2 n=$3 timeout=${4:-300} got=0 i
    for ((i = 0; i < timeout; i += 2)); do
        got=$(sql "$db" -c "SELECT coalesce(sum(lines), 0) FROM processed_batches WHERE query_id = '$query'" < /dev/null)
        ((got >= n)) && break
        sleep 2
    done
    echo "query $query in $db: $got lines accounted (waited for $n)"
    ((got >= n))
}

total_published() { awk '{ s += $3 } END { print s + 0 }' "$1"; }

# Row counts and a 12-character fingerprint of every table the job writes, by business content only.
fingerprint() {
    local db=$1
    sql "$db" -F ' ' <<'SQL'
SELECT 'raw_events', count(*), left(md5(coalesce(string_agg(r, E'\n' ORDER BY r), '')), 12) FROM (
    SELECT concat_ws('|', event_id, event_time, session_id, customer_id, product_id, category, category_source,
        event_type, quantity, unit_price_ghs, currency, device, city, event_time_raw, quantity_raw, unit_price_raw,
        category_raw, event_type_raw, is_price_converted, is_price_unusable, is_quantity_invalid, content_sig,
        extra_value) AS r FROM raw_events) t;
SELECT 'scoreboard', count(*), left(md5(coalesce(string_agg(r, E'\n' ORDER BY r), '')), 12) || ' sum_n=' || coalesce(sum(n), 0)
FROM (SELECT concat_ws('|', minute, category, event_type, n) AS r, n FROM scoreboard) t;
SELECT 'quarantine_events', count(*), left(md5(coalesce(string_agg(r, E'\n' ORDER BY r), '')), 12) FROM (
    SELECT reason || '|' || md5(raw_line) AS r FROM quarantine_events) t;
SELECT 'late_arrivals', count(*), left(md5(coalesce(string_agg(r, E'\n' ORDER BY r), '')), 12) FROM (
    SELECT concat_ws('|', event_id, delay_seconds, beyond_threshold) AS r FROM late_arrivals) t;
SELECT 'processed_batches', count(*), 'lines=' || coalesce(sum(lines), 0) || ' inserted=' || coalesce(sum(inserted), 0)
    || ' dup_id=' || coalesce(sum(dup_id), 0) || ' dup_quarantined=' || coalesce(sum(dup_quarantined), 0)
FROM processed_batches;
SELECT 'checks', (SELECT count(*) FROM batch_reconciliation WHERE unaccounted <> 0) || ' batches with unaccounted lines',
    CASE WHEN (SELECT coalesce(sum(n), 0) FROM scoreboard) = (SELECT count(*) FROM raw_events)
         THEN 'scoreboard total = raw_events' ELSE 'scoreboard total <> raw_events' END
    || ', staging rows ' || (SELECT count(*) FROM stg_events);
SQL
}

outcomes() {
    sql "$1" -F ' ' -c "SELECT 'outcome', o, sum(n) FROM processed_batches,
        LATERAL (VALUES ('header_line', headers), ('inserted', inserted), ('dup_id', dup_id),
                        ('truncated_row', truncated_row), ('unexpected_columns', unexpected_columns),
                        ('missing_event_id', missing_event_id), ('bad_event_time', bad_event_time),
                        ('unmapped_value', unmapped_value), ('invalid_purchase_quantity', invalid_purchase_quantity),
                        ('id_reused', id_reused), ('suspected_content_duplicate', suspected_content_duplicate),
                        ('dup_quarantined', dup_quarantined)) v(o, n)
        ${2:+WHERE query_id = '$2'} GROUP BY o ORDER BY o" < /dev/null
}

step_k2() {
    begin k2_job_reads_topic "$@"
    local after=$SCRATCH/k1_after.txt before=$SCRATCH/k1_before.txt
    test -s "$after" || { echo "run k1-publish first" >&2; return 1; }
    local n
    n=$(join "$before" "$after" | awk '{ s += $5 - $3 } END { print s }')
    echo "## messages on $TOPIC from k1: $n"
    new_db "$KAFKA_DB"
    local log query
    log=$(job_start "$KAFKA_DB")
    query=$(query_id_of "$log")
    echo "## job log $log, query $query"
    wait_lines "$KAFKA_DB" "$query" "$n" 300
    grep -E '^(batch|trigger)' "$log"
    echo "## outcomes (processed_batches)"
    outcomes "$KAFKA_DB" "$query"
    echo "## fingerprint $KAFKA_DB"
    fingerprint "$KAFKA_DB"
    echo "## fingerprint $REF_DB"
    fingerprint "$REF_DB"
    echo "## the job keeps running; stop it with: bash tools/kafka_proofs.sh stop"
    stats
}

# K-diff: the folder reference against the Kafka database, row for row on business content (PLAN_KAFKA D8).
step_kdiff() {
    begin kdiff "$@"
    local a=$REF_DB b=$KAFKA_DB name
    local -A queries=(
        [raw_events]="SELECT concat_ws('|', event_id, event_time, session_id, customer_id, product_id, category,
            category_source, event_type, quantity, unit_price_ghs, currency, device, city, event_time_raw, quantity_raw,
            unit_price_raw, category_raw, event_type_raw, is_price_converted, is_price_unusable, is_quantity_invalid,
            content_sig, extra_value) FROM raw_events"
        [raw_events_event_id]="SELECT event_id FROM raw_events"
        [scoreboard]="SELECT concat_ws('|', minute, category, event_type, n) FROM scoreboard"
        [quarantine_reason_line]="SELECT reason || '|' || md5(raw_line) FROM quarantine_events"
        [late_arrivals]="SELECT concat_ws('|', event_id, delay_seconds, beyond_threshold) FROM late_arrivals"
        [late_arrivals_event_id]="SELECT event_id FROM late_arrivals"
    )
    for name in raw_events raw_events_event_id scoreboard quarantine_reason_line late_arrivals late_arrivals_event_id; do
        sql "$a" -c "${queries[$name]}" < /dev/null | sort > "$SCRATCH/kdiff_${name}_ref.txt"
        sql "$b" -c "${queries[$name]}" < /dev/null | sort > "$SCRATCH/kdiff_${name}_kafka.txt"
        printf '%-24s folder=%-5s topic=%-5s same=%-5s folder_only=%-4s topic_only=%s\n' "$name" \
            "$(wc -l < "$SCRATCH/kdiff_${name}_ref.txt")" "$(wc -l < "$SCRATCH/kdiff_${name}_kafka.txt")" \
            "$(comm -12 "$SCRATCH/kdiff_${name}_ref.txt" "$SCRATCH/kdiff_${name}_kafka.txt" | wc -l)" \
            "$(comm -23 "$SCRATCH/kdiff_${name}_ref.txt" "$SCRATCH/kdiff_${name}_kafka.txt" | wc -l)" \
            "$(comm -13 "$SCRATCH/kdiff_${name}_ref.txt" "$SCRATCH/kdiff_${name}_kafka.txt" | wc -l)"
    done
    echo "## quarantine by reason: folder | topic"
    join -a1 -a2 -e0 -o 0,1.2,2.2 \
        <(sql "$a" -F ' ' -c "SELECT reason, count(*) FROM quarantine_events GROUP BY 1 ORDER BY 1" < /dev/null) \
        <(sql "$b" -F ' ' -c "SELECT reason, count(*) FROM quarantine_events GROUP BY 1 ORDER BY 1" < /dev/null)
    echo "## outcomes in processed_batches: folder | topic"
    join -a1 -a2 -e0 -o 0,1.2,2.2 <(outcomes "$a" | awk '{ print $2, $3 }') <(outcomes "$b" | awk '{ print $2, $3 }')
    echo "## late_arrivals rows that differ (event_id|delay_seconds|beyond_threshold)"
    echo "folder only:"
    comm -23 "$SCRATCH/kdiff_late_arrivals_ref.txt" "$SCRATCH/kdiff_late_arrivals_kafka.txt" | sed 's/^/  /'
    echo "topic only:"
    comm -13 "$SCRATCH/kdiff_late_arrivals_ref.txt" "$SCRATCH/kdiff_late_arrivals_kafka.txt" | sed 's/^/  /'
    echo "## landed_at: topic (message timestamp) minus folder (file modification time), per stored event"
    echo "## a difference between two arrival clocks for the same rows, not a latency measurement"
    sql "$a" -F ' ' -c "SELECT event_id, extract(epoch FROM landed_at) FROM raw_events" < /dev/null | sort > "$SCRATCH/kdiff_landed_ref.txt"
    sql "$b" -F ' ' -c "SELECT event_id, extract(epoch FROM landed_at) FROM raw_events" < /dev/null | sort > "$SCRATCH/kdiff_landed_kafka.txt"
    join "$SCRATCH/kdiff_landed_ref.txt" "$SCRATCH/kdiff_landed_kafka.txt" |
        awk '{ d = $3 - $2; n++; s += d; if (n == 1 || d < lo) lo = d; if (n == 1 || d > hi) hi = d }
             END { printf "events %d, seconds min %.3f, mean %.3f, max %.3f\n", n, lo, s / n, hi }'
    stats
}

# Lines accounted per query against the messages published, plus the database's own checks.
account() {
    local db=$1
    sql "$db" -F ' ' -c "SELECT 'query', query_id, count(*) AS batches, sum(lines) AS lines, sum(inserted) AS inserted
        FROM processed_batches GROUP BY query_id ORDER BY min(processed_at)" < /dev/null
    fingerprint "$db" | grep -E '^(checks|processed_batches|raw_events|scoreboard)'
}

# D7: a live --sink kafka run while the job keeps running; the lines are reconciled by offsets.
step_k2_live() {
    local minutes=${1:-1}
    begin k2_live_run "$@"
    local log query before=$SCRATCH/live_before.txt after=$SCRATCH/live_after.txt
    log=$(ls -t "$JOB_LOGS"/kafka_job_"$KAFKA_DB"_*.log | head -1)
    query=$(query_id_of "$log")
    [[ -n $(spark_jobs) ]] || { echo "the Kafka job is not running" >&2; return 1; }
    local done_before
    done_before=$(sql "$KAFKA_DB" -c "SELECT coalesce(sum(lines), 0) FROM processed_batches WHERE query_id = '$query'" < /dev/null)
    offsets "$TOPIC" > "$before"
    echo "## offsets before"; cat "$before"
    echo "## query $query had accounted $done_before lines"
    show "$PY" event_generator.py --cohort cohort_1 --sink kafka --topic "$TOPIC" --minutes "$minutes" | tail -3
    offsets "$TOPIC" > "$after"
    echo "## offsets after"; cat "$after"
    local n
    n=$(join "$before" "$after" | awk '{ s += $5 - $3 } END { print s }')
    echo "## published during the live run: $n messages"
    wait_lines "$KAFKA_DB" "$query" "$((done_before + n))" 300
    sleep 6 # one more trigger: a batch that read more than expected would show here
    local now
    now=$(sql "$KAFKA_DB" -c "SELECT coalesce(sum(lines), 0) FROM processed_batches WHERE query_id = '$query'" < /dev/null)
    echo "## lines accounted for the live run: $((now - done_before)) of $n published"
    echo "LIVE RECONCILE BY OFFSETS: $([[ $((now - done_before)) -eq $n ]] && echo PASS || echo FAIL)"
    consume_range "$TOPIC" "$before" "$after" "$SCRATCH/live_messages.txt"
    echo "## consumed the live range: $(wc -l < "$SCRATCH/live_messages.txt") records"
    echo "## outcomes for the whole query so far"
    outcomes "$KAFKA_DB" "$query"
    account "$KAFKA_DB"
    grep -E '^batch' "$log" | tail -25
    stats
}

# Inside the container: waits until a batch is in flight (offsets/N written, commits/N not), then SIGKILLs the job.
readonly KILL_IN_FLIGHT='
ck=$1
for i in $(seq 1 1200); do
    o=$(ls "$ck/offsets" 2>/dev/null | grep -E "^[0-9]+$" | sort -n | tail -1)
    c=$(ls "$ck/commits" 2>/dev/null | grep -E "^[0-9]+$" | sort -n | tail -1)
    if [ -n "$o" ] && [ "$o" -gt "${c:--1}" ]; then
        pkill -KILL -f "[s]tream_events_kafka.py"
        echo "SIGKILL at $(date -u +%FT%T.%3NZ): last batch started $o, last batch committed ${c:-none}"
        exit 0
    fi
    sleep 0.05
done
echo "no batch in flight within 60 s"
exit 1'

# D1 of runbook.md, for the Kafka query: what was in flight when the job died.
in_flight() {
    local db=$1 ck=$2 query=$3 s c
    s=$(docker compose exec -T spark bash -c "ls $ck/offsets | grep -E '^[0-9]+$' | sort -n | tail -1" < /dev/null)
    c=$(docker compose exec -T spark bash -c "ls $ck/commits | grep -E '^[0-9]+$' | sort -n | tail -1" < /dev/null)
    echo "last batch started: $s; last batch committed: ${c:-none}"
    echo "offsets of batch $s:"
    docker compose exec -T spark bash -c "tail -1 $ck/offsets/$s" < /dev/null | sed 's/^/  /'
    echo "batch $s stored in the database: $(sql "$db" -c "SELECT CASE WHEN count(*) = 1 THEN 'yes' ELSE 'no' END
        FROM processed_batches WHERE query_id = '$query' AND batch_id = $s" < /dev/null)"
    echo "its lines in staging: $(sql "$db" -c "SELECT count(*) FROM stg_events WHERE query_id = '$query' AND batch_id = $s" < /dev/null)"
}

# K3: SIGKILL mid-batch, several tries during a live publish, restart with the same checkpoint, reconcile.
step_k3() {
    local tries=${1:-3} minutes=${2:-2}
    begin k3_kill_mid_batch "$@"
    local log query ck=$CK/stream_events_kafka_$KAFKA_DB gen t i
    log=$(ls -t "$JOB_LOGS"/kafka_job_"$KAFKA_DB"_*.log | head -1)
    query=$(query_id_of "$log")
    [[ -n $(spark_jobs) ]] || { echo "the Kafka job is not running" >&2; return 1; }
    echo "## before"; account "$KAFKA_DB"
    "$PY" event_generator.py --cohort cohort_1 --sink kafka --topic "$TOPIC" --minutes "$minutes" \
        > "$SCRATCH/k3_generator.log" 2>&1 &
    gen=$!
    echo "## live publish started at $(date -u +%FT%TZ): generator --sink kafka --minutes $minutes (pid $gen)"
    for ((t = 1; t <= tries; t++)); do
        echo "## try $t"
        docker compose exec -T spark bash -c "$KILL_IN_FLIGHT" _ "$ck" < /dev/null || true
        sleep 2
        echo "processes left: $(spark_jobs | wc -l)"
        grep -E '^batch' "$log" | tail -2
        in_flight "$KAFKA_DB" "$ck" "$query"
        log=$(job_start "$KAFKA_DB")
        echo "restarted, log $log, query $(query_id_of "$log")"
        for i in {1..90}; do # the restart first redoes or skips the batch that was in flight
            grep -q -E '^batch' "$log" && break
            sleep 1
        done
        grep -E '^batch' "$log" | head -1
    done
    wait "$gen"
    echo "## live publish ended at $(date -u +%FT%TZ): $(tail -2 "$SCRATCH/k3_generator.log" | head -1)"
    local total
    offsets "$TOPIC" > "$SCRATCH/k3_after.txt"
    total=$(total_published "$SCRATCH/k3_after.txt")
    echo "## offsets now"; cat "$SCRATCH/k3_after.txt"
    echo "## messages on the topic: $total (all from offset 0; this query has read the topic from earliest)"
    wait_lines "$KAFKA_DB" "$query" "$total" 300
    sleep 6
    echo "## restarts of the same query: every log since the first shows the same query id"
    grep -h '^started:' "$JOB_LOGS"/kafka_job_"$KAFKA_DB"_*.log | sed 's/.* query_id=\([^ ]*\) .*/  \1/' | sort | uniq -c
    echo "## batch lines in the restarted logs (retries of a stored batch print 'already processed')"
    grep -h -E '^batch' $(ls -t "$JOB_LOGS"/kafka_job_"$KAFKA_DB"_*.log | head -"$tries") | sort -t' ' -k2 -n | head -60
    local lines
    lines=$(sql "$KAFKA_DB" -c "SELECT coalesce(sum(lines), 0) FROM processed_batches WHERE query_id = '$query'" < /dev/null)
    echo "## lines accounted $lines, messages on the topic $total"
    echo "## after"; account "$KAFKA_DB"
    sql "$KAFKA_DB" -F ' ' -c "SELECT 'distinct batch ids', count(DISTINCT batch_id), 'rows', count(*) FROM processed_batches WHERE query_id = '$query'" < /dev/null
    echo "K3: $([[ $lines -eq $total ]] && echo "PASS (nothing lost, nothing doubled in the line accounting)" || echo FAIL)"
    stats
}

# Outcome totals of the batches a query stored after a given batch id.
outcomes_after() {
    local db=$1 query=$2 after=$3
    sql "$db" -F ' ' -c "SELECT sum(lines), sum(headers), sum(inserted), sum(dup_id), sum(dup_quarantined),
        sum(truncated_row + unexpected_columns + missing_event_id + bad_event_time + unmapped_value
            + invalid_purchase_quantity + id_reused + suspected_content_duplicate)
        FROM processed_batches WHERE query_id = '$query' AND batch_id > $after" < /dev/null |
        awk '{ print "lines " $1 "\nheader_line " $2 "\ninserted " $3 "\ndup_id " $4 "\ndup_quarantined " $5 "\nnewly_quarantined " $6 }'
}

# K4 on the topic: publish the same window a second time while the job runs.
step_k4_topic() {
    begin k4_reupload_topic "$@"
    local log query before=$SCRATCH/k4_before.txt after=$SCRATCH/k4_after.txt last
    log=$(ls -t "$JOB_LOGS"/kafka_job_"$KAFKA_DB"_*.log | head -1)
    query=$(query_id_of "$log")
    [[ -n $(spark_jobs) ]] || { echo "the Kafka job is not running" >&2; return 1; }
    last=$(sql "$KAFKA_DB" -c "SELECT max(batch_id) FROM processed_batches WHERE query_id = '$query'" < /dev/null)
    echo "## before (last batch $last)"; fingerprint "$KAFKA_DB"
    offsets "$TOPIC" > "$before"
    show "$PY" event_generator.py --cohort cohort_1 --replay "./$SRC" --sink kafka --topic "$TOPIC" | tail -2
    offsets "$TOPIC" > "$after"
    local n total
    n=$(join "$before" "$after" | awk '{ s += $5 - $3 } END { print s }')
    total=$(total_published "$after")
    echo "## published again: $n messages; on the topic now: $total"
    consume_range "$TOPIC" "$before" "$after" "$SCRATCH/k4_messages.txt"
    byte_check "$SRC" "$SCRATCH/k4_messages.txt"
    wait_lines "$KAFKA_DB" "$query" "$total" 300
    sleep 6
    echo "## after"; fingerprint "$KAFKA_DB"
    echo "## outcomes of the batches that read the second publish"
    outcomes_after "$KAFKA_DB" "$query" "$last"
    stats
}

# K4 on the folder path: the generator's folder-mode replay of the same window, read by the K0 pair.
step_k4_folder() {
    begin k4_reupload_folder "$@"
    local copy=landing_kafka_ref_replay box query last
    test ! -e "$copy" || { echo "$copy exists: refusing to overwrite it" >&2; return 1; }
    [[ -z $(spark_jobs) ]] || { echo "stop the Kafka job first: one Spark job at a time" >&2; return 1; }
    box=$(docker compose exec -T spark bash -c 'ls -d /tmp/kloudkart_kafka_ref_*/landing | tail -1' < /dev/null)
    query=$(sql "$REF_DB" -c "SELECT query_id FROM processed_batches ORDER BY processed_at LIMIT 1" < /dev/null)
    last=$(sql "$REF_DB" -c "SELECT max(batch_id) FROM processed_batches" < /dev/null)
    echo "## before (K0 pair: $REF_DB, $box, last batch $last)"; fingerprint "$REF_DB"
    show "$PY" event_generator.py --cohort cohort_1 --replay "./$SRC" --out "./$copy" | tail -2
    echo "## $copy: $(ls "$copy" | wc -l) files, $(cat "$copy"/*.csv | wc -l) lines; first $(ls "$copy" | head -1)"
    tar --format=posix -C "$copy" -cf - . | docker compose exec -T spark tar -C "$box" -xf -
    local flog=$JOB_LOGS/k4_folder_job_$(stamp).log
    echo "\$ PGDATABASE=$REF_DB LANDING_DIR=$box spark-submit /opt/kloudkart/jobs/stream_events.py --once"
    docker compose exec -T -e "PGDATABASE=$REF_DB" -e "LANDING_DIR=$box" spark \
        spark-submit /opt/kloudkart/jobs/stream_events.py --once < /dev/null > "$flog" 2>&1
    grep -E '^(started|batch|stopped)|Error|Exception' "$flog"
    echo "## after"; fingerprint "$REF_DB"
    echo "## outcomes of the batch that read the re-uploaded files"
    outcomes_after "$REF_DB" "$query" "$last"
    stats
}

# Runs the Kafka job once in the foreground: reads what is on the topic, then stops. Prints the log path.
job_once() {
    local db=$1
    shift
    [[ -z $(spark_jobs) ]] || { echo "a Spark job is already running" >&2; return 1; }
    local log=$JOB_LOGS/kafka_job_${db}_$(stamp)_once.log
    echo "\$ PGDATABASE=$db spark-submit /opt/kloudkart/jobs/stream_events_kafka.py --once $*" >&2
    docker compose exec -T -e "PGDATABASE=$db" spark \
        spark-submit /opt/kloudkart/jobs/stream_events_kafka.py --once "$@" < /dev/null > "$log" 2>&1
    grep -E '^(started|batch|stopped)|Error|Exception' "$log" >&2
    echo "$log"
}

checkpoint_listing() {
    local ck=$1
    echo "checkpoint $ck:"
    docker compose exec -T spark bash -c "for d in offsets commits; do echo \"  \$d: \$(ls $ck/\$d 2>/dev/null | grep -E '^[0-9]+$' | sort -n | tr '\n' ' ')\"; done;
        last=\$(ls $ck/offsets 2>/dev/null | grep -E '^[0-9]+$' | sort -n | tail -1);
        [ -n \"\$last\" ] && echo \"  offsets of batch \$last: \$(tail -1 $ck/offsets/\$last)\"" < /dev/null
}

groups() {
    echo "## rpk group list"
    rpk group list
    local g
    for g in $(rpk group list | awk 'NR > 1 { print $2 }'); do
        echo "## rpk group describe $g"
        rpk group describe "$g" || true
    done
}

# K5a: the Kafka query's checkpoint is lost; a new checkpoint starts from earliest (X4: a new name, no deletion).
step_k5a() {
    begin k5a_lost_checkpoint_earliest "$@"
    [[ -z $(spark_jobs) ]] || { echo "stop the Kafka job first" >&2; return 1; }
    local name=stream_events_kafka_${KAFKA_DB}_lost_$(stamp) log query old
    old=$(query_id_of "$(ls -t "$JOB_LOGS"/kafka_job_"$KAFKA_DB"_2*Z.log | head -1)")
    echo "## the old query $old, its checkpoint is left in place"
    checkpoint_listing "$CK/stream_events_kafka_$KAFKA_DB"
    echo "## before"; fingerprint "$KAFKA_DB"
    echo "## messages on the topic: $(offsets "$TOPIC" | awk '{ s += $3 } END { print s }')"
    log=$(job_once "$KAFKA_DB" --checkpoint-name "$name" --starting-offsets earliest)
    query=$(query_id_of "$log")
    echo "## new query $query (new checkpoint $name)"
    checkpoint_listing "$CK/$name"
    echo "## after"; fingerprint "$KAFKA_DB"
    echo "## the new query's batches: did the sentinel recognise them? (claims are keyed by query id and batch id)"
    sql "$KAFKA_DB" -F ' ' -c "SELECT 'batch', batch_id, 'lines', lines, 'inserted', inserted, 'dup_id', dup_id,
        'dup_quarantined', dup_quarantined, 'newly_quarantined', truncated_row + unexpected_columns + missing_event_id
        + bad_event_time + unmapped_value + invalid_purchase_quantity + id_reused + suspected_content_duplicate
        FROM processed_batches WHERE query_id = '$query' ORDER BY batch_id" < /dev/null
    echo "## 'already processed, skipped' lines in the new log: $(grep -c 'already processed' "$log" || true)"
    echo "## quarantine rows added by the new query, by reason"
    sql "$KAFKA_DB" -F ' ' -c "SELECT reason, count(*) FROM quarantine_events WHERE query_id = '$query' GROUP BY 1" < /dev/null
    groups
    stats
}

# K5b: a throwaway topic and pair. Set 1 read, set 2 published while stopped, checkpoint lost, restart from latest.
step_k5b() {
    begin k5b_lost_checkpoint_latest "$@"
    [[ -z $(spark_jobs) ]] || { echo "stop the Kafka job first" >&2; return 1; }
    local topic=shopper-events-k5 db=${KAFKA_DB}_k5 log query
    show rpk topic create "$topic" -p 3
    new_db "$db"
    offsets "$topic" > "$SCRATCH/k5b_0.txt"
    echo "## set 1: the replay window"
    "$PY" event_generator.py --cohort cohort_1 --replay "./$SRC" --sink kafka --topic "$topic" | tail -1
    offsets "$topic" > "$SCRATCH/k5b_1.txt"
    cat "$SCRATCH/k5b_1.txt"
    log=$(job_once "$db" --topic "$topic" --starting-offsets earliest)
    echo "## first query $(query_id_of "$log") read set 1 and stopped"
    fingerprint "$db" | grep -E '^(raw_events|processed_batches)'
    echo "## set 2: a live run published while the job is stopped"
    "$PY" event_generator.py --cohort cohort_1 --sink kafka --topic "$topic" --minutes 1 | tail -2 | head -1
    offsets "$topic" > "$SCRATCH/k5b_2.txt"
    echo "## set 2 per partition (start end)"
    join "$SCRATCH/k5b_1.txt" "$SCRATCH/k5b_2.txt" | awk '{ n = $5 - $3; t += n; print "partition " $1 ": " $3 " to " $5 ", " n } END { print "set 2 messages: " t }'
    consume_range "$topic" "$SCRATCH/k5b_1.txt" "$SCRATCH/k5b_2.txt" "$SCRATCH/k5b_set2.txt"
    echo "## checkpoint lost: restart under a new checkpoint name with startingOffsets=latest"
    log=$(job_once "$db" --topic "$topic" --checkpoint-name "stream_events_kafka_${db}_lost_$(stamp)" --starting-offsets latest)
    query=$(query_id_of "$log")
    echo "## the restarted query $query read: $(sql "$db" -c "SELECT coalesce(sum(lines), 0) FROM processed_batches WHERE query_id = '$query'" < /dev/null) lines"
    checkpoint_listing "$CK/$(sed -n 's/^started:.* checkpoint=[^ ]*\/\([^ /]*\) .*/\1/p' "$log")"
    fingerprint "$db" | grep -E '^(raw_events|processed_batches|scoreboard)'
    echo "## what set 2 held, never read (event_id and event_type from the CSV value; ids already stored excluded)"
    sql "$db" -c "SELECT event_id FROM raw_events" < /dev/null | sort > "$SCRATCH/k5b_stored_ids.txt"
    python3 -I - "$SCRATCH/k5b_set2.txt" "$SCRATCH/k5b_stored_ids.txt" <<'PYTHON'
import base64, collections, csv, sys
stored = set(open(sys.argv[2]).read().split())
rows = [next(csv.reader([base64.b64decode(r.split("\t")[-1]).decode()])) for r in open(sys.argv[1])]
new = [r for r in rows if r and r[0] and r[0] not in stored]
print(f"messages in set 2: {len(rows)}; with an event_id not stored: {len(new)}")
print("event types of those (as written):", dict(collections.Counter(r[6].strip().lower() if len(r) > 6 else "?" for r in new).most_common()))
PYTHON
    stats
}

# K6: retention, as the broker reports it. No waiting for expiry.
step_k6() {
    begin k6_retention "$@"
    show rpk topic describe "$TOPIC" -c
    local key
    for key in log_retention_ms retention_bytes log_cleanup_policy retention_local_target_ms_default \
        cloud_storage_enabled; do
        echo "\$ rpk cluster config get $key"
        rpk cluster config get "$key" || true
    done
    echo "## log start offsets (0 means nothing has been removed by retention)"
    offsets "$TOPIC"
    stats
}

# K7: partitions. Whole topic consumed: balance, session keys, reused event IDs.
step_k7() {
    begin k7_partitions "$@"
    local zero=$SCRATCH/k7_zero.txt now=$SCRATCH/k7_now.txt all=$SCRATCH/k7_all.txt
    offsets "$TOPIC" > "$now"
    awk '{ print $1, $2, $2 }' "$now" > "$zero"
    consume_range "$TOPIC" "$zero" "$now" "$all"
    echo "## consumed the whole topic: $(wc -l < "$all") records"
    python3 -I - "$all" <<'PYTHON'
import base64, collections, csv, sys
per_part = collections.Counter()
key_parts = collections.defaultdict(set)
id_sessions = collections.defaultdict(set)
id_parts = collections.defaultdict(set)
no_key = collections.Counter()
for rec in open(sys.argv[1]):
    part, _, _, _, key, _, value = rec.rstrip("\n").split("\t")
    per_part[part] += 1
    if key:
        key_parts[base64.b64decode(key)].add(part)
    else:
        no_key[part] += 1
    row = next(csv.reader([base64.b64decode(value).decode()]), [])
    if len(row) >= 3 and row[0].strip():
        id_sessions[row[0]].add(row[2])
        id_parts[row[0]].add(part)
print("messages per partition:", dict(sorted(per_part.items())))
print("messages with no key (blank session_id), per partition:", dict(sorted(no_key.items())))
print(f"distinct session keys: {len(key_parts)}; keys found in more than one partition: {sum(len(v) > 1 for v in key_parts.values())}")
multi = [i for i, v in id_sessions.items() if len(v) > 1]
print(f"distinct event_ids: {len(id_sessions)}; event_ids under more than one session_id: {len(multi)}")
print(f"  of those, event_ids found in more than one partition: {sum(len(id_parts[i]) > 1 for i in multi)}")
print(f"event_ids found in more than one partition (any reason): {sum(len(v) > 1 for v in id_parts.values())}")
PYTHON
    stats
}

# D7: a live --sink kafka run with the generator's truth manifest (--emit-truth, hidden from --help), on a fresh pair
# (own topic, database and checkpoint), reconciled with the lines the job accounted for.
step_k2_truth() {
    local minutes=${1:-1}
    begin k2_live_truth "$@"
    local topic=shopper-events-d7 db=${KAFKA_DB}_d7 log query manifest=$SCRATCH/d7_truth_$(stamp).json
    show rpk topic create "$topic" -p 3
    new_db "$db"
    log=$(job_start "$db" --topic "$topic")
    query=$(query_id_of "$log")
    echo "## job log $log, query $query, checkpoint stream_events_kafka_$db"
    offsets "$topic" > "$SCRATCH/d7_before.txt"
    show "$PY" event_generator.py --cohort cohort_1 --sink kafka --topic "$topic" --minutes "$minutes" \
        --emit-truth "$manifest" | tail -4
    offsets "$topic" > "$SCRATCH/d7_after.txt"
    echo "## offsets after (partition log_start high_watermark)"; cat "$SCRATCH/d7_after.txt"
    local n
    n=$(join "$SCRATCH/d7_before.txt" "$SCRATCH/d7_after.txt" | awk '{ s += $5 - $3 } END { print s }')
    wait_lines "$db" "$query" "$n" 300
    sleep 6
    consume_range "$topic" "$SCRATCH/d7_before.txt" "$SCRATCH/d7_after.txt" "$SCRATCH/d7_messages.txt"
    local accounted
    accounted=$(sql "$db" -c "SELECT coalesce(sum(lines), 0) FROM processed_batches WHERE query_id = '$query'" < /dev/null)
    echo "## manifest $manifest (outside the repository): $(cksum < "$manifest")"
    python3 -I - "$manifest" "$SCRATCH/d7_messages.txt" "$n" "$accounted" <<'PYTHON'
import collections, json, sys
truth = json.load(open(sys.argv[1]))
published, accounted = int(sys.argv[3]), int(sys.argv[4])
consumed = collections.Counter(line.split("\t")[5] for line in open(sys.argv[2]))
files = truth["files"]
print(f"manifest: cohort={truth['cohort']} batches={truth['batches']} rows={truth['rows']} files[]={len(files)}")
first = files[0] if files else None
print("shape of files[0]:", {k: type(v).__name__ for k, v in first.items()} if isinstance(first, dict) else type(first).__name__)
print(f"messages published (sum of offset deltas): {published}")
print(f"messages consumed: {sum(consumed.values())} under {len(consumed)} batch_file headers")
print(f"lines accounted by the job (processed_batches.lines): {accounted}")
ok = truth["rows"] == published == accounted == sum(consumed.values())
# per-file comparison when the manifest gives a name and a row count per file
if isinstance(first, dict):
    name_key = next((k for k in ("file", "name", "batch_file") if k in first), None)
    rows_key = next((k for k in ("rows", "n_rows", "count") if k in first), None)
    if name_key and rows_key:
        want = {f[name_key]: f[rows_key] for f in files}
        diff = {k: (want.get(k), consumed.get(k)) for k in set(want) | set(consumed) if want.get(k) != consumed.get(k)}
        print(f"per file ({name_key}, {rows_key}) against batch_file header counts: {len(want)} files, {len(diff)} differ")
        for k, v in sorted(diff.items())[:5]:
            print("  differs:", k, v)
        ok = ok and not diff
    else:
        print("per-file comparison not made: no name and row-count keys in files[]")
print("D7 RECONCILE WITH TRUTH MANIFEST: " + ("PASS" if ok else "FAIL"))
PYTHON
    echo "## the job's checks"
    fingerprint "$db"
    outcomes "$db" "$query"
    job_stop
    stats
}

main() {
    INVOCATION="$*"
    readonly INVOCATION
    local step=${1:-}
    shift || true
    case $step in
        k1-publish) step_k1_publish "$@" ;;
        k1-check)
            begin k1_byte_check "$@"
            byte_check "$SRC" "$SCRATCH/k1_messages.txt"
            ;;
        k0) step_k0 "$@" ;;
        k2) step_k2 "$@" ;;
        kdiff) step_kdiff "$@" ;;
        k2-live) step_k2_live "$@" ;;
        k2-truth) step_k2_truth "$@" ;;
        k3) step_k3 "$@" ;;
        k4-topic) step_k4_topic "$@" ;;
        k4-folder) step_k4_folder "$@" ;;
        k5a) step_k5a "$@" ;;
        k5b) step_k5b "$@" ;;
        k6) step_k6 "$@" ;;
        k7) step_k7 "$@" ;;
        stop) job_stop ;;
        fingerprint) fingerprint "$@" ;;
        *)
            echo "usage: bash tools/kafka_proofs.sh {k1-publish|k0|k2|stop|fingerprint DB} [arguments]" >&2
            return 2
            ;;
    esac
}

main "$@"
