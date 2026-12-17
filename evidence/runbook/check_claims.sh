#!/usr/bin/env bash
# Checks the runbook's claims on checkpoints, database names and poison batches. Uses a copy of the rehearsal's
# landed files, a throwaway database and checkpoints in the Spark container's /tmp. Removes all three at the end.
#   bash evidence/runbook/check_claims.sh OLD_JOB_FILE   (the job from before the drill 2 change)
cd "$(dirname "$0")/../.."; DB=kloudkart_rbcheck; BOX=/tmp/rbcheck; IN=$(mktemp -d)
sql()   { docker compose exec -T db psql -U kloudkart -d $DB -v ON_ERROR_STOP=1 -qAt "$@"; }
new_db() { docker compose exec -T db psql -U kloudkart -d kloudkart -qc "SET client_min_messages = warning" -c "DROP DATABASE IF EXISTS $DB" -c "CREATE DATABASE $DB" < /dev/null; for f in "$@"; do sql -f - < $f; done; }
box()   { docker compose exec -T -e PGDATABASE=$DB -e LANDING_DIR=$BOX/landing -e CHECKPOINT_DIR=$BOX/$CKPT spark "$@"; }
job()   { box spark-submit $1 --once > $IN.log 2>&1 < /dev/null; echo "    job exit $?"; grep -E '^(batch|stopped)' $IN.log | sed 's/^/    /'; grep -E 'psycopg\.errors|DETAIL' $IN.log | sort -u | cut -c1-230 | sed 's/^/    /'; }
state() { sql -c "SELECT '    stored ' || (SELECT count(*) FROM raw_events) || ', scoreboard ' || (SELECT coalesce(sum(n),0) FROM scoreboard) || ', quarantined ' || (SELECT count(*) FROM quarantine_events) || ', batches ' || (SELECT count(*) FROM processed_batches) || ', staging ' || (SELECT count(*) FROM stg_events)" < /dev/null; }
proof() { python3 -I tools/oracle.py $IN --lines | box python3 $1 --final-state | grep -E 'DIFF|RESULT' | sed 's/^/    /'; }
NEW=/opt/kloudkart/jobs/stream_events.py; OLD=$BOX/old/stream_events.py; REC=/opt/kloudkart/jobs/reconcile.py
cp -p landing_rb1/*.csv $IN/; echo "input: $(ls $IN | wc -l) files, $(cat $IN/* | wc -l) lines"
docker compose exec -T spark mkdir -p $BOX/landing $BOX/old < /dev/null
tar --format=posix -C $IN -cf - . | docker compose exec -T spark tar -C $BOX/landing -xf -
docker compose exec -T spark bash -c "cat > $OLD" < "$1"
ALL="sql/001_schema.sql sql/002_product_category.sql sql/003_staging.sql sql/004_scoreboard_v2.sql sql/005_scoreboard_switch.sql"
echo "1. New database from sql/001 to 005, new checkpoint"; CKPT=ck1; new_db $ALL; job $NEW; state; proof $REC
echo "2. Checkpoint lost, database intact: every file is read again"; CKPT=ck2; job $NEW; state; proof $REC
echo "3. Database emptied (same name), checkpoint kept"; CKPT=ck1; new_db $ALL; job $NEW; state
echo "4. Then a new checkpoint for the empty database"; CKPT=ck3; job $NEW; state; proof $REC
echo "5. Old job code on the switched scoreboard: a CHECK violation, run twice"; CKPT=ck4; new_db $ALL; job $OLD; state; job $OLD; state
echo "6. Code corrected, same checkpoint"; job $NEW; state; proof $REC
docker compose exec -T spark rm -rf $BOX < /dev/null; docker compose exec -T db psql -U kloudkart -d kloudkart -qc "DROP DATABASE $DB" < /dev/null; rm -rf $IN $IN.log
echo "throwaway database, folder and checkpoints removed"
