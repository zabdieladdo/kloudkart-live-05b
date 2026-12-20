#!/usr/bin/env bash
# Repeatable pipeline tests. Run from anywhere on the host:  bash tests/run_pipeline_tests.sh
#
# Input: the 60 sample files shipped in tests/fixtures/landing_60/, checked against tests/fixtures/landing_60.sha256
# and copied to a temporary folder. Each copy's modification time is set from the clock in its file name
# (events_<seq>_<yyyymmddThhmmss>.csv, UTC), so landing order and lateness are the same on every machine.
# Uses its own database, checkpoints and landing copy in the containers and removes them at the end. The real
# tables, checkpoints and landing/ are not used.
# TEST 6 kills the job with SIGKILL twice over: inside the routing transaction, and after that
# transaction but before Spark recorded the batch (produced by removing the test checkpoint's last commit).
# Output: evidence/pipeline/tests_<UTC>.txt. Exit code 1 if any test fails.
# No -e on purpose: every test runs and each failure is counted; the script exits 1 at the end if any check failed.
set -uo pipefail
cd "$(dirname "$0")/.."
export PYTHONDONTWRITEBYTECODE=1

readonly FIXTURES=tests/fixtures/landing_60
readonly MANIFEST=tests/fixtures/landing_60.sha256
readonly DB=kloudkart_test_$$
readonly BOX=/tmp/$DB                                    # in the Spark container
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
# Keep testing after a mismatch so the report captures every failed assertion.
expect_reconciliation() {
    local status=0
    reconcile || status=$?
    expect "reconcile exit code" 0 "$status"
}

expect_baseline_contents() {
    local actual
    if actual=$(contents); then
        expect "contents equal to test 1" "$baseline_contents" "$actual"
    else
        echo "  FAIL unable to read stored contents"
        FAILED=$((FAILED + 1))
    fi
}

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

# Events the oracle stores that landed more than 300 s after they happened, by the copies' modification times.
late_expected() { python3 -I tools/oracle.py "$INPUT/landing" --lines | python3 -c "
import csv, hashlib, os, sys
from datetime import datetime, timezone
rows = []
for r in csv.DictReader(sys.stdin):
    if r['outcome'] != 'inserted':
        continue
    delay = os.stat(os.path.join(sys.argv[1], r['source_file'])).st_mtime - datetime.fromisoformat(r['event_time']).replace(tzinfo=timezone.utc).timestamp()
    if delay > 300:
        rows.append(f\"{r['event_id']}:{'true' if delay > 1800 else 'false'}\")
rows.sort(key=lambda t: t.encode())
print(len(rows), hashlib.md5(','.join(rows).encode()).hexdigest() if rows else '-')" "$INPUT/landing"; }

cleanup() {
    docker compose exec -T spark bash -c "rm -rf '$BOX'" < /dev/null
    admin -c "DROP DATABASE IF EXISTS $DB WITH (FORCE)" < /dev/null
    rm -rf "$INPUT"
}
trap cleanup EXIT

run_tests() {
    echo "Pipeline tests, $(date -u +%FT%TZ). Functional tests, not measurements."
    (cd "$FIXTURES" && sha256sum -c --quiet ../landing_60.sha256) || { echo "fixtures do not match the manifest"; return 1; }
    mkdir "$INPUT/landing"
    awk '{print $2}' "$MANIFEST" | (cd "$FIXTURES" && xargs cp -t "$INPUT/landing")
    for f in "$INPUT"/landing/*.csv; do                  # modification time = the clock in the file name, UTC
        t=$(basename "$f" | sed -E 's/^events_[0-9]+_([0-9]{4})([0-9]{2})([0-9]{2})T([0-9]{2})([0-9]{2})([0-9]{2})\.csv$/\1-\2-\3T\4:\5:\6Z/')
        touch -d "$t" "$f" || { echo "cannot set the time of $f"; return 1; }
    done
    docker compose exec -T spark mkdir -p "$BOX" < /dev/null
    tar --format=posix -C "$INPUT" -cf - landing | docker compose exec -T spark tar -C "$BOX" -xf -
    echo "input: $(ls "$INPUT/landing" | wc -l) files, $(cat "$INPUT"/landing/* | wc -l) lines, times from the file names; database $DB"

    echo; echo "TEST 1: one batch matches the oracle"
    CHECKPOINT=ck1; new_db
    job --once; expect "job exit code" 0 $?
    expect_reconciliation
    local baseline_contents
    baseline_contents=$(contents)
    echo "    $(counts); contents $baseline_contents"
    expect "ingested_files: files, lines" "60 4776" "$(sql -c "SELECT count(*) || ' ' || sum(lines) FROM ingested_files")"
    # Lateness depends on landing times, so the job is compared with the oracle under the same times, not with a fixed count.
    expect "late_arrivals equal the oracle's events more than 300 s late (count, hash)" "$(late_expected)" \
        "$(sql -c "SELECT count(*) || ' ' || coalesce(md5(string_agg(event_id || ':' || beyond_threshold, ',' ORDER BY event_id COLLATE \"C\")), '-') FROM late_arrivals")"
    expect "views and cart adds with quantity <= 0: stored NULL, value as sent kept, flagged; no purchase, none <= 0 stored" \
        "29 29 0 -2:11,-1:9,0:9 0" "$(sql -c "SELECT count(*) || ' ' || count(*) FILTER (WHERE is_quantity_invalid) || ' ' ||
            count(*) FILTER (WHERE event_type = 'purchase') FROM raw_events WHERE quantity IS NULL") $(sql -c "SELECT
            string_agg(quantity_raw || ':' || n, ',' ORDER BY quantity_raw::int) FROM (SELECT quantity_raw, count(*) n FROM raw_events
            WHERE quantity IS NULL GROUP BY 1) a") $(sql -c "SELECT count(*) FROM raw_events WHERE quantity <= 0")"

    echo; echo "TEST 2: batches of 7 files store the same as one batch"
    CHECKPOINT=ck2; new_db
    job --once --max-files 7; expect "job exit code" 0 $?
    expect "number of batches" 9 "$(sql -c 'SELECT count(*) FROM processed_batches')"
    expect_reconciliation
    expect_baseline_contents

    echo; echo "TEST 3: a failure after staging stores nothing, and the retry is clean"
    CHECKPOINT=ck3; new_db
    sql -c "ALTER TABLE product_category RENAME TO product_category_hidden"
    job --once; expect "job exit code" 1 $?
    expect "staged lines left by the failed batch" 4776 "$(sql -c 'SELECT count(*) FROM stg_events')"
    expect "stored by the failed batch" "0 raw, 0 quarantined, 0 on scoreboard, 0 batches" "$(counts)"
    sql -c "ALTER TABLE product_category_hidden RENAME TO product_category"
    job --once; expect "job exit code after the cause is removed" 0 $?
    expect_reconciliation
    expect_baseline_contents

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
    expect_reconciliation
    expect_baseline_contents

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
    expect_reconciliation
    expect_baseline_contents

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
        expect_reconciliation
    done

    echo; echo "TEST 8: a line is used only if it has as many fields as its file's header (13 at most)"
    LAND=wide; mkdir "$INPUT/wide"
    local names=event_id,event_time,session_id,customer_id,product_id,category,event_type,quantity,unit_price,currency,device,city
    line() { echo "$1,2026-12-16 10:00:0$2,s-$1,c-1,9001,Phones and Accessories,${4:-view},1,10.00,GHS,ios,$3"; }
    # File 1 (a): a header of 13 names. Lines with 13 fields are used; one with 12 is short, one with 14 is long.
    { echo "$names,ab_variant"; line a1 1 Accra,B; line a2 2 Accra, purchase; line a3 3 '"Accra, North",A'; line a4 4 Accra
      line a1 1 Accra,A; line a5 5 Accra,B,x; echo 'a6,2026-12-16 10:00:06,s-a6,c-1'; } > "$INPUT/wide/events_000001_20261216T100010.csv"
    # File 2 (c): no header. 12 fields are used, 13 are not.
    { line b1 1 Accra,B; line b2 2 Accra; } > "$INPUT/wide/events_000002_20261216T100013.csv"
    # File 3 (b): a header of 12 names. A line with 13 fields is not used.
    { echo "$names"; line c1 1 Accra; line c2 2 Accra,B; } > "$INPUT/wide/events_000003_20261216T100016.csv"
    # File 4: 13 names, but the first 12 are not the documented ones, so it is not a header.
    { echo "ab_variant,$names"; line d1 1 Accra,B; } > "$INPUT/wide/events_000004_20261216T100019.csv"
    for f in 1:10 2:13 3:16 4:19; do touch -d "2026-12-16T10:00:${f#*:}Z" "$INPUT"/wide/events_00000${f%:*}_*; done
    tar --format=posix -C "$INPUT" -cf - wide | docker compose exec -T spark tar -C "$BOX" -xf -
    expect "oracle: outcomes" "1 dup_id,2 header_line,5 inserted,2 truncated_row,5 unexpected_columns" \
        "$(python3 -I tools/oracle.py "$INPUT/wide" --lines | python3 -c "import csv, sys, collections
print(','.join(f'{n} {o}' for o, n in sorted(collections.Counter(r['outcome'] for r in csv.DictReader(sys.stdin)).items())))")"
    CHECKPOINT=ck8; new_db
    job --once; expect "job exit code" 0 $?
    expect "(a) 13 names, 13 fields: used; 12-field line in headerless and 12-name files used" "a1=B a2=- a3=A b2=- c1=-" \
        "$(sql -c "SELECT string_agg(event_id || '=' || coalesce(extra_value, '-'), ' ' ORDER BY event_id) FROM raw_events")"
    expect "(a) quoted comma kept in its own field" "Accra, North" "$(sql -c "SELECT city FROM raw_events WHERE event_id = 'a3'")"
    expect "(b) 12 names, 13 fields: quarantined, nothing stored" "unexpected_columns 3:3 0" \
        "$(sql -c "SELECT reason || ' ' || substr(source_file, 13, 1) || ':' || line_no FROM quarantine_events WHERE raw_line LIKE 'c2,%'") $(sql -c "SELECT count(*) FROM raw_events WHERE event_id = 'c2'")"
    expect "(c) no header, 13 fields: quarantined, nothing stored" "unexpected_columns 2:1 0" \
        "$(sql -c "SELECT reason || ' ' || substr(source_file, 13, 1) || ':' || line_no FROM quarantine_events WHERE raw_line LIKE 'b1,%'") $(sql -c "SELECT count(*) FROM raw_events WHERE event_id = 'b1'")"
    expect "all lines set aside" "truncated_row 1:5,truncated_row 1:8,unexpected_columns 1:7,unexpected_columns 2:1,unexpected_columns 3:3,unexpected_columns 4:1,unexpected_columns 4:2" \
        "$(sql -c "SELECT string_agg(reason || ' ' || substr(source_file, 13, 1) || ':' || line_no, ',' ORDER BY reason, source_file, line_no) FROM quarantine_events")"
    expect_reconciliation
    for f in sql/0*.sql; do sql -f - < "$f" 2> /dev/null; done
    reconcile; expect "reconcile exit code after running sql/ again" 0 $?

    echo; echo "TEST 9: tools/single_process_ingest.py stores the same as the Spark job"
    LAND=landing; new_db; local single=$BOX/single_process_ingest.py
    docker compose exec -T spark bash -c "cat > $single" < tools/single_process_ingest.py
    sql -c "ALTER TABLE product_category RENAME TO product_category_hidden"
    spark python3 $single --once --max-files 7 > /dev/null 2>&1 < /dev/null; expect "a failure after staging: exit code" 1 $?
    expect "stored by the failed batch" "0 raw, 0 quarantined, 0 on scoreboard, 0 batches" "$(counts)"
    sql -c "ALTER TABLE product_category_hidden RENAME TO product_category"
    spark python3 $single --once --max-files 7 > /dev/null < /dev/null; expect "exit code after the cause is removed" 0 $?
    expect_reconciliation
    expect_baseline_contents
    spark python3 $single --once > /dev/null < /dev/null
    expect "a second start reads nothing" "9" "$(sql -c 'SELECT count(*) FROM processed_batches')"
    sql -c "TRUNCATE ingested_files"; spark python3 $single --once > /dev/null < /dev/null
    reconcile --final-state; expect "file list lost, every file read again: reconcile --final-state exit code" 0 $?
    expect "contents still equal to test 1" "$baseline_contents" "$(contents)"
    LAND=wide; new_db; spark python3 $single --once > /dev/null < /dev/null; reconcile; expect "lines with more than 12 fields: reconcile exit code" 0 $?

    echo; echo "TEST 10: an event type or category not on the list goes to quarantine as unmapped_value, and the batch is not stopped"
    LAND=unmapped; mkdir "$INPUT/unmapped"
    # u1: unknown event type, known product. u2: unknown product and unknown category. u3: a normal view.
    { echo "$names"; line u1 1 Accra refund
      echo "u2,2026-12-16 10:00:02,s-u2,c-1,99999,Toys,view,1,10.00,GHS,ios,Accra"; line u3 3 Accra; } > "$INPUT/unmapped/events_000001_20261216T100010.csv"
    touch -d "2026-12-16T10:00:10Z" "$INPUT"/unmapped/events_000001_*
    tar --format=posix -C "$INPUT" -cf - unmapped | docker compose exec -T spark tar -C "$BOX" -xf -
    expect "oracle: outcomes" "1 header_line,1 inserted,2 unmapped_value" \
        "$(python3 -I tools/oracle.py "$INPUT/unmapped" --lines | python3 -c "import csv, sys, collections
print(','.join(f'{n} {o}' for o, n in sorted(collections.Counter(r['outcome'] for r in csv.DictReader(sys.stdin)).items())))")"
    CHECKPOINT=ck10; new_db
    job --once; expect "job exit code" 0 $?
    expect "quarantined as unmapped_value, with the original line" "u1 unmapped_value 1:2,u2 unmapped_value 1:3" \
        "$(sql -c "SELECT string_agg(split_part(raw_line, ',', 1) || ' ' || reason || ' ' || substr(source_file, 13, 1) || ':' || line_no, ',' ORDER BY line_no) FROM quarantine_events")"
    expect "nothing stored for u1 and u2; u3 stored" "u3" "$(sql -c "SELECT string_agg(event_id, ',') FROM raw_events")"
    expect "scoreboard moved by u3 only" "1 raw, 2 quarantined, 1 on scoreboard, 1 batches" "$(counts)"
    expect "batch counted 2 unmapped_value" "2" "$(sql -c "SELECT sum(unmapped_value) FROM processed_batches")"
    expect_reconciliation
    new_db; spark python3 $single --once > /dev/null < /dev/null; expect "single process: exit code" 0 $?
    expect "single process: same outcome" "1 raw, 2 quarantined, 1 on scoreboard, 1 batches" "$(counts)"
    reconcile; expect "single process: reconcile exit code" 0 $?

    echo; echo "TEST 11: blank IDs cannot claim a purchase signature"
    LAND=identity
    CHECKPOINT=ck11
    local identity_dir="$INPUT/$LAND"
    local first_file=events_000001_20261216T100010.csv
    local replay_file=events_000002_20261216T100020.csv
    mkdir "$identity_dir" || return 1
    cat > "$identity_dir/$first_file" <<'CSV'
event_id,event_time,session_id,customer_id,product_id,category,event_type,quantity,unit_price,currency,device,city
,2026-12-16 10:00:00,s1,c1,9009,Appliances,purchase,1,10.00,GHS,ios,Accra
,2026-12-16 10:00:01,s2,c2,9009,Appliances,purchase,1,10.00,GHS,ios,Accra
   ,2026-12-16 10:00:02,s3,c3,9009,Appliances,purchase,1,10.00,GHS,ios,Accra
p1,2026-12-16 10:00:00,s1,c1,9009,Appliances,purchase,1,10.00,GHS,ios,Accra
p2,2026-12-16 10:00:00,s1,c1,9009,Appliances,purchase,2,10.00,GHS,ios,Accra
p3,2026-12-16 10:00:03,s1,c1,9009,Appliances,purchase,1,10.00,GHS,ios,Accra
CSV
    touch -d "2026-12-16T10:00:10Z" "$identity_dir/$first_file" || return 1
    tar --format=posix -C "$INPUT" -cf - "$LAND" | docker compose exec -T spark tar -C "$BOX" -xf - || return 1
    new_db
    job --once; expect "identity job exit" 0 $?
    expect "only valid purchases claim signatures" "p1,p3" "$(sql -c "SELECT string_agg(event_id, ',' ORDER BY event_id) FROM raw_events")"
    expect "three missing IDs held" 3 "$(sql -c "SELECT count(*) FROM quarantine_events WHERE reason='missing_event_id'")"
    expect "second valid ID held for review" p2 "$(sql -c "SELECT split_part(raw_line, ',', 1) FROM quarantine_events WHERE reason='suspected_content_duplicate'")"
    expect "two counted purchases" 2 "$(sql -c "SELECT sum(n) FROM scoreboard WHERE event_type='purchase'")"
    reconcile; expect "identity reconciliation" 0 $?
    local identity_hash
    identity_hash=$(contents) || return 1
    cp "$identity_dir/$first_file" "$identity_dir/$replay_file" || return 1
    touch -d "2026-12-16T10:00:20Z" "$identity_dir/$replay_file" || return 1
    tar --format=posix -C "$INPUT" -cf - "$LAND/$replay_file" | docker compose exec -T spark tar -C "$BOX" -xf - || return 1
    job --once; expect "identity replay exit" 0 $?
    expect "replay preserves all stored data" "$identity_hash" "$(contents)"
    expect "replay held four repeated lines" 4 "$(sql -c "SELECT sum(dup_quarantined) FROM processed_batches")"
    reconcile; expect "identity replay reconciliation" 0 $?
    new_db
    spark python3 "$single" --once > /dev/null < /dev/null; expect "single process identity exit" 0 $?
    expect "single process identity result" "$identity_hash" "$(contents)"
    reconcile; expect "single process identity reconciliation" 0 $?

    echo; echo "TEST 12: prices fit the destination and preserve purchase counts"
    LAND=prices
    CHECKPOINT=ck12
    mkdir "$INPUT/$LAND" || return 1
    {
        echo "$names"
        cat <<'CSV'
m01,2026-12-16 10:00:00,s-m01,c-1,9009,Appliances,purchase,1,9999999999.99,GHS,ios,Accra
m02,2026-12-16 10:00:00,s-m02,c-1,9009,Appliances,purchase,1,9999999999.995,GHS,ios,Accra
m03,2026-12-16 10:00:00,s-m03,c-1,9009,Appliances,purchase,1,10000000000,GHS,ios,Accra
m04,2026-12-16 10:00:00,s-m04,c-1,9009,Appliances,purchase,1,0.004,GHS,ios,Accra
m05,2026-12-16 10:00:00,s-m05,c-1,9009,Appliances,purchase,1,0.005,GHS,ios,Accra
m06,2026-12-16 10:00:00,s-m06,c-1,9009,Appliances,purchase,1,125,GHp,ios,Accra
m07,2026-12-16 10:00:00,s-m07,c-1,9009,Appliances,purchase,1,0.5,GHp,ios,Accra
m08,2026-12-16 10:00:00,s-m08,c-1,9009,Appliances,purchase,1,123,USD,ios,Accra
m09,2026-12-16 10:00:00,s-m09,c-1,9009,Appliances,purchase,1,-5,GHS,ios,Accra
m10,2026-12-16 10:00:00,s-m10,c-1,9009,Appliances,purchase,1,0,GHS,ios,Accra
m11,2026-12-16 10:00:00,s-m11,c-1,9009,Appliances,purchase,1,N/A,GHS,ios,Accra
m12,2026-12-16 10:00:00,s-m12,c-1,9009,Appliances,purchase,1,100000000000000,GHS,ios,Accra
CSV
    } > "$INPUT/$LAND/events_000001_20261216T100010.csv"
    touch -d "2026-12-16T10:00:10Z" "$INPUT/$LAND"/*.csv || return 1
    tar --format=posix -C "$INPUT" -cf - "$LAND" | docker compose exec -T spark tar -C "$BOX" -xf - || return 1
    local engine
    for engine in spark single; do
        new_db
        if [ "$engine" = spark ]; then
            job --once
        else
            spark python3 "$single" --once > /dev/null < /dev/null
        fi
        expect "$engine price job exit" 0 $?
        expect "$engine purchase count" 12 "$(sql -c "SELECT sum(n) FROM scoreboard WHERE event_type='purchase'")"
        expect "$engine exact prices by ID" "m01=9999999999.99,m05=0.01,m06=1.25,m07=0.01" \
            "$(sql -c "SELECT string_agg(event_id || '=' || unit_price_ghs::text, ',' ORDER BY event_id) FROM raw_events WHERE unit_price_ghs IS NOT NULL")"
        expect "$engine unusable prices" 8 "$(sql -c "SELECT count(*) FROM raw_events WHERE is_price_unusable")"
        expect "$engine converted prices" 2 "$(sql -c "SELECT count(*) FROM raw_events WHERE is_price_converted")"
        expect "$engine preserves overflow text" 9999999999.995 "$(sql -c "SELECT unit_price_raw FROM raw_events WHERE event_id='m02'")"
        reconcile; expect "$engine price reconciliation" 0 $?
    done

    echo; (cd "$FIXTURES" && sha256sum -c --quiet ../landing_60.sha256) && echo "fixtures: the 60 files still match the manifest"
    [ $FAILED = 0 ] && echo "RESULT: PASS" || echo "RESULT: FAIL, $FAILED checks"
    return $((FAILED > 0))
}

mkdir -p evidence/pipeline
run_tests 2>&1 | tee "$OUT"
rc=${PIPESTATUS[0]}
echo "saved: $OUT"
exit "$rc"
