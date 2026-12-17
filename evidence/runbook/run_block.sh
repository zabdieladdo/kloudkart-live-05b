#!/usr/bin/env bash
# Rehearsal helper: runs labelled blocks of runbook.md exactly as written, after block A1 with the pair
# names changed, and appends commands and output to a transcript.
#   bash evidence/runbook/run_block.sh TRANSCRIPT A6 P2 ...
cd "$(dirname "$0")/../.."; OUT=$1; shift
block() { awk -v id="$1" '/^```(bash|sql)$/ {f=1; next} /^```$/ {f=0; on=0} f && ($0 == "# " id || $0 == "-- " id) {on=1} on' runbook.md; }
A1=$(block A1 | sed 's#LANDING_DIR=./landing PGDATABASE=kloudkart #LANDING_DIR=./landing_rb1 PGDATABASE=kloudkart_rb1 #')
for id in "$@"; do
    { echo; echo "######## $(date -u +%FT%TZ) block $id"; block "$id"; echo "-------- output"; } >> "$OUT"
    echo "######## $(date -u +%T) $id"
    [ -n "$(block "$id")" ] || { echo "NO SUCH BLOCK"; continue; }
    bash -c "$A1
$(block "$id")" 2>&1 | tee -a "$OUT"
done
