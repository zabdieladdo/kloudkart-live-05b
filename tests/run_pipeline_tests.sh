#!/usr/bin/env bash
# Repeatable pipeline tests. Run from anywhere on the host:  bash tests/run_pipeline_tests.sh
#
# Input: the 60 files in the landing manifest, checked against it and copied, so later files in landing/
# do not change the result. Uses its own database, checkpoints and landing copy in the containers and
# removes them at the end. The real tables, checkpoint and landing/ are only read.
# TEST 6 kills the job with SIGKILL twice over: inside the routing transaction, and after that
# transaction but before Spark recorded the batch (produced by removing the test checkpoint's last commit).
# Output: evidence/pipeline/tests_<UTC>.txt. Exit code 1 if any test fails.
set -uo pipefail
cd "$(dirname "$0")/.."
export PYTHONDONTWRITEBYTECODE=1

MANIFEST=evidence/findings/landing_manifest_20261216T153053Z.sha256
DB=kloudkart_test_$$
BOX=/tmp/$DB                                    # in the Spark container
INPUT=$(mktemp -d)                              # on the host, for the oracle
OUT=evidence/pipeline/tests_$(date -u +%Y%m%dT%H%M%SZ).txt
FAILED=0

sql()   { docker compose exec -T db psql -U kloudkart -d "$DB" -v ON_ERROR_STOP=1 -qAt "$@"; }
admin() { docker compose exec -T db psql -U kloudkart -d kloudkart -v ON_ERROR_STOP=1 -q "$@"; }
LAND=landing                                    # folder under $INPUT and $BOX that the job and the oracle read
spark() { docker compose exec -T -e PGDATABASE="$DB" -e LANDING_DIR="$BOX/$LAND" -e CHECKPOINT_DIR="$BOX/$CHECKPOINT" spark "$@"; }
job()   { spark spark-submit /opt/kloudkart/jobs/stream_events.py "$@" > "$INPUT/job.log" 2>&1; local rc=$?
          grep -E '^(started|batch|stop)|^psycopg\.errors' "$INPUT/job.log" | sed 's/^/    /'; return $rc; }
reconcile() { python3 -I tools/oracle.py "$INPUT/$LAND" --lines | spark python3 /opt/kloudkart/jobs/reconcile.py "$@" > "$INPUT/rec.log"; local rc=$?
          grep -E 'DIFF|RESULT' "$INPUT/rec.log" | sed 's/^/    /'; return $rc; }
expect() { if [ "$2" = "$3" ]; then echo "  PASS $1 ($3)"; else echo "  FAIL $1: expected '$2', got '$3'"; FAILED=$((FAILED + 1)); fi; }
new_db() { admin -c "DROP DATABASE IF EXISTS $DB" -c "CREATE DATABASE $DB"; for f in sql/0*.sql; do sql -f - < "$f"; done; }
counts() { sql -c "SELECT (SELECT count(*) FROM raw_events) || ' raw, ' || (SELECT count(*) FROM quarantine_events) || ' quarantined, ' ||
                   (SELECT coalesce(sum(n), 0) FROM scoreboard) || ' on scoreboard, ' || (SELECT count(*) FROM processed_batches) || ' batches'"; }
# Everything stored, except the columns that say which batch wrote it and when.
contents() { sql -c "SELECT md5(string_agg(t, E'\n' ORDER BY t COLLATE \"C\")) FROM (
    SELECT 'r' || (to_jsonb(r) - '{query_id,batch_id,ingested_at}'::text[])::text AS t FROM raw_events r
    UNION ALL SELECT 'q' || (to_jsonb(x) - '{query_id,batch_id,created_at}'::text[])::text FROM quarantine_events x
    UNION ALL SELECT 's' || to_jsonb(s)::text FROM scoreboard s
    UNION ALL SELECT 'l' || to_jsonb(l)::text FROM late_arrivals l) a"; }

wait_for() { for _ in $(seq $(($1 * 2))); do [ "$(sql -c "$2" < /dev/null)" = t ] && return 0; sleep 0.5; done
             echo "  FAIL timed out waiting for: $2"; FAILED=$((FAILED + 1)); return 1; }
# Signals only the processes started for this test's database. $1 = signal, $2 = command pattern.
signal_job() { docker compose exec -T spark bash -c "for p in \$(pgrep -f '$2'); do grep -qz '^PGDATABASE=$DB\$' /proc/\$p/environ && kill -$1 \$p; done; true" < /dev/null; }
clean_stop() { signal_job TERM '^python3 .*stream_events.py'; }
hard_kill()  { signal_job KILL 'stream_events.py|pyspark'; }

cleanup() {
    docker compose exec -T spark bash -c "rm -rf '$BOX'" < /dev/null
    admin -c "DROP DATABASE IF EXISTS $DB WITH (FORCE)" < /dev/null
    rm -rf "$INPUT"
}
trap cleanup EXIT

run_tests() {
    echo "Pipeline tests, $(date -u +%FT%TZ). Functional tests, not measurements."
    (cd landing && sha256sum -c --quiet "../$MANIFEST") || { echo "input does not match the manifest"; return 1; }
    mkdir "$INPUT/landing"
    awk '{print $2}' "$MANIFEST" | (cd landing && xargs cp -p -t "$INPUT/landing")
    docker compose exec -T spark mkdir -p "$BOX" < /dev/null
    tar --format=posix -C "$INPUT" -cf - landing | docker compose exec -T spark tar -C "$BOX" -xf -
    echo "input: $(ls "$INPUT/landing" | wc -l) files, $(cat "$INPUT"/landing/* | wc -l) lines; database $DB"

    echo; echo "TEST 1: one batch matches the oracle"
    CHECKPOINT=ck1; new_db
    job --once; expect "job exit code" 0 $?
    reconcile; expect "reconcile exit code" 0 $?
    local one; one=$(contents); echo "    $(counts); contents $one"

    echo; echo "TEST 2: batches of 7 files store the same as one batch"
    CHECKPOINT=ck2; new_db
    job --once --max-files 7; expect "job exit code" 0 $?
    expect "number of batches" 9 "$(sql -c 'SELECT count(*) FROM processed_batches')"
    reconcile; expect "reconcile exit code" 0 $?
    expect "contents equal to test 1" "$one" "$(contents)"

    echo; echo "TEST 3: a failure after staging stores nothing, and the retry is clean"
    CHECKPOINT=ck3; new_db
    sql -c "ALTER TABLE product_category RENAME TO product_category_hidden"
    job --once; expect "job exit code" 1 $?
    expect "staged lines left by the failed batch" 4776 "$(sql -c 'SELECT count(*) FROM stg_events')"
    expect "stored by the failed batch" "0 raw, 0 quarantined, 0 on scoreboard, 0 batches" "$(counts)"
    sql -c "ALTER TABLE product_category_hidden RENAME TO product_category"
    job --once; expect "job exit code after the cause is removed" 0 $?
    reconcile; expect "reconcile exit code" 0 $?
    expect "contents equal to test 1" "$one" "$(contents)"

    echo; echo "TEST 4: reconcile fails when rows are wrong"
    sql -c "UPDATE processed_batches SET dup_id = dup_id + 1, lines = lines + 1"
    reconcile; expect "changed batch counter: exit code" 1 $?
    reconcile --final-state; expect "changed batch counter, --final-state: exit code" 0 $?
    sql -c "UPDATE scoreboard SET n = n + 1 WHERE ctid = (SELECT min(ctid) FROM scoreboard)"
    reconcile --final-state; expect "changed scoreboard row: exit code" 1 $?
    sql -c "UPDATE scoreboard SET n = n - 1 WHERE ctid = (SELECT max(ctid) FROM scoreboard)" \
        -c "UPDATE quarantine_events SET reason = 'bad_event_time' WHERE ctid = (SELECT min(ctid) FROM quarantine_events WHERE reason = 'truncated_row')"
    reconcile --final-state; expect "changed quarantine reason: exit code" 1 $?

    echo; echo "TEST 5: continuous mode stops cleanly when asked"
    CHECKPOINT=ck5; new_db
    ( job --trigger-seconds 5; echo $? > "$INPUT/rc" ) < /dev/null & local runner=$!
    wait_for 60 "SELECT count(*) = 1 FROM processed_batches"
    clean_stop; wait $runner
    expect "job exit code" 0 "$(cat "$INPUT/rc")"
    reconcile; expect "reconcile exit code" 0 $?
    expect "contents equal to test 1" "$one" "$(contents)"

    echo; echo "TEST 6: hard kill in continuous mode, then restart"
    CHECKPOINT=ck6; new_db
    ( job --trigger-seconds 1 --max-files 7 < /dev/null; echo $? > "$INPUT/rc" ) & runner=$!
    wait_for 60 "SELECT count(*) >= 2 FROM processed_batches"
    # Hold the scoreboard: the next batch inserts its events, then waits here with nothing committed.
    ( sql -c "SET application_name = 'holder'" -c "BEGIN" -c "LOCK TABLE scoreboard IN EXCLUSIVE MODE" -c "SELECT pg_sleep(120)" < /dev/null > /dev/null 2>&1 ) & local holder=$!
    wait_for 30 "SELECT count(*) > 0 FROM pg_stat_activity WHERE datname = '$DB' AND wait_event_type = 'Lock'"
    expect "a batch is stuck inside its transaction" t "$(sql -c "SELECT count(*) = 1 FROM pg_stat_activity WHERE datname = '$DB' AND wait_event_type = 'Lock' AND query LIKE '%INSERT INTO scoreboard%'")"
    local before; before=$(counts); echo "    before the kill: $before; staged lines $(sql -c 'SELECT count(*) FROM stg_events')"
    hard_kill; wait $runner
    expect "job exit code after SIGKILL" 137 "$(cat "$INPUT/rc")"
    sql -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '$DB' AND application_name = 'holder'" > /dev/null; wait $holder
    wait_for 30 "SELECT count(*) = 0 FROM pg_stat_activity WHERE datname = '$DB' AND pid <> pg_backend_pid()"
    expect "the killed batch stored nothing" "$before" "$(counts)"
    echo "    staged lines left behind: $(sql -c 'SELECT count(*) FROM stg_events')"

    echo "  -- restart, then a kill after the database commit but before Spark's"
    # A one-hour trigger: this run takes one batch at once, then waits, so no later batch has started.
    ( job --trigger-seconds 3600 --max-files 7 < /dev/null; echo $? > "$INPUT/rc" ) & runner=$!
    wait_for 90 "SELECT count(*) >= 3 FROM processed_batches"
    hard_kill; wait $runner
    expect "job exit code after SIGKILL" 137 "$(cat "$INPUT/rc")"
    wait_for 30 "SELECT count(*) = 0 FROM pg_stat_activity WHERE datname = '$DB' AND pid <> pg_backend_pid()"
    local last; last=$(sql -c "SELECT max(batch_id) FROM processed_batches")
    docker compose exec -T spark bash -c "cd $BOX/ck6/stream_events_$DB/commits && rm -f $last .$last.crc" < /dev/null
    expect "last batch started, last batch marked done" "$last $((last - 1))" "$(docker compose exec -T spark bash -c \
        "cd $BOX/ck6/stream_events_$DB && echo \$(ls offsets | sort -n | tail -1) \$(ls commits | sort -n | tail -1)" < /dev/null)"
    before=$(counts); echo "    before the restart: $before; batch $last is stored but not marked done in the checkpoint"

    echo "  -- restart and let it finish"
    ( job --trigger-seconds 1 --max-files 7 < /dev/null; echo $? > "$INPUT/rc" ) & runner=$!
    wait_for 90 "SELECT coalesce(sum(lines), 0) >= 4776 FROM processed_batches"
    clean_stop; wait $runner
    expect "job exit code" 0 "$(cat "$INPUT/rc")"
    expect "batch $last was recognised and skipped" 1 "$(grep -c "^batch $last: already processed, skipped" "$INPUT/job.log")"
    reconcile --final-state; expect "reconcile --final-state exit code" 0 $?
    reconcile; expect "reconcile exit code" 0 $?
    expect "contents equal to test 1" "$one" "$(contents)"

    echo; echo "TEST 7: the first file to land wins a reused id, even with the higher sequence number"
    LAND=reverse; mkdir "$INPUT/reverse"
    local high=events_000009_20261216T100010.csv low=events_000003_20261216T100020.csv
    echo 'e-reused,2026-12-16 10:00:05,s-one,c-1,9001,Phones and Accessories,view,1,10.00,GHS,ios,Accra' > "$INPUT/reverse/$high"
    echo 'e-reused,2026-12-16 10:00:15,s-two,c-2,9015,Fashion,purchase,1,20.00,GHS,android,Tema' > "$INPUT/reverse/$low"
    touch -d '2026-12-16T10:00:10Z' "$INPUT/reverse/$high"; touch -d '2026-12-16T10:00:20Z' "$INPUT/reverse/$low"
    tar --format=posix -C "$INPUT" -cf - reverse | docker compose exec -T spark tar -C "$BOX" -xf -
    expect "oracle: file that keeps the id" "$high" "$(python3 -I tools/oracle.py "$INPUT/reverse" --lines | awk -F, '$3 == "inserted" {print $1}')"
    for files in 1000 1; do
        CHECKPOINT=ck7_$files; new_db
        job --once --max-files $files; expect "job exit code, up to $files files per batch" 0 $?
        expect "job: file that keeps the id" "$high" "$(sql -c 'SELECT source_file FROM raw_events')"
        expect "job: file quarantined" "id_reused $low" "$(sql -c "SELECT reason || ' ' || source_file FROM quarantine_events")"
        reconcile; expect "reconcile exit code" 0 $?
    done

    echo; (cd landing && sha256sum -c --quiet "../$MANIFEST") && echo "landing/: the 60 files still match the manifest"
    [ $FAILED = 0 ] && echo "RESULT: PASS" || echo "RESULT: FAIL, $FAILED checks"
    return $((FAILED > 0))
}

mkdir -p evidence/pipeline
run_tests 2>&1 | tee "$OUT"
rc=${PIPESTATUS[0]}
echo "saved: $OUT"
exit "$rc"
