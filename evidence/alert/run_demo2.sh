#!/usr/bin/env bash
# Freshness alert demonstration to the brief's rule, in a fresh pair. Job and alert commands are the blocks of runbook.md.
# Plays: idle, live feed, job killed, alert fires, reminder after 10 minutes, job restarted, alert clears.
#   bash evidence/alert/run_demo2.sh alert2
set -uo pipefail
cd "$(dirname "$0")/../.."; NAME=$1; TS=$(date -u +%Y%m%dT%H%M%SZ); E=evidence/alert; DB=kloudkart_$NAME
block() { awk -v id="$1" '/^```(bash|sql)$/ {f=1; next} /^```$/ {f=0; on=0} f && $0 == "# " id {on=1} on' runbook.md; }
A1=$(block A1 | sed "s#LANDING_DIR=./landing PGDATABASE=kloudkart #LANDING_DIR=./landing_$NAME PGDATABASE=$DB #")
rb()  { echo "$(now) runbook block $1"; bash -c "$A1
$(block "$1")" 2>&1 | grep -v '^ Container' | sed 's/^/    /'; }
now() { date -u +%FT%TZ; }
alert() { docker logs "freshness_$DB" 2>&1; }
wait_alert() { for _ in $(seq $(($2 / 2))); do alert | grep -q "$1, email sent" && return; sleep 2; done; echo "$(now) TIMED OUT waiting for $1"; }
feed() { python3 event_generator.py --cohort cohort_1 --out "./landing_$NAME" --minutes "$1" < /dev/null > $E/feed_$TS.txt 2>&1; }
run() {
    rb N1; rb A2; rb A3; rb A4
    curl -s -X DELETE http://localhost:8025/api/v1/messages > /dev/null 2>&1; rb H1
    echo "$(now) == idle: job running, no files"; sleep 30; alert | tail -1
    echo "$(now) == feed starts (cohort_1)"; feed 14 & local f=$!
    sleep 45; echo "$(now) == job killed with SIGKILL"
    docker compose exec -T spark pkill -KILL -f '[s]tream_events.py|[p]yspark' < /dev/null
    wait_alert FIRED 120; echo "$(now) alert has fired"
    wait_alert REMINDER 720; echo "$(now) reminder sent"; sleep 10
    echo "$(now) == job restarted"; rb D1; rb D2; rb A4
    wait_alert CLEARED 300; echo "$(now) alert has cleared"
    wait $f; echo "$(now) == feed ended"; sleep 20; alert | tail -1
    rb A5; rb P2; docker stop "freshness_$DB" > /dev/null
}
run 2>&1 | tee $E/demo2_$TS.txt &
MAIN=$!
for _ in $(seq 120); do docker logs "freshness_$DB" > /dev/null 2>&1 && break; sleep 1; done
docker logs -f "freshness_$DB" > $E/checks2_$TS.txt 2>&1
wait $MAIN
i=0; for id in $(curl -s 'http://localhost:8025/api/v1/messages?limit=50' | python3 -c "import json,sys; print(*[m['ID'] for m in reversed(json.load(sys.stdin)['messages'])])"); do
    i=$((i + 1)); curl -s "http://localhost:8025/api/v1/message/$id/raw" > $E/email2_${i}_$TS.eml; done
echo "emails saved: $i"
for f in $(ls -t evidence/job_logs/job_*.log | head -2); do cp -p "$f" $E/; done
