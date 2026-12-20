# Runbook: live shopper scoreboard

For a teammate on call who has never seen the code. "The owner" below is Zabdiel Addo, who wrote and runs this pipeline. Every command runs on the host, from the repo root. Each block has a label, such as `A1`; run the blocks in the order the steps give.

**Scope.** The December 16 run was a rehearsal. Its final quarantine comparison failed by one row. Later clean rebuilds passed. Record each instructor drill separately with UTC times, source coverage, query and batch IDs, and reconciliation output. Never point the one-minute writer at kloudkart_rb1, which has the five-minute rehearsal schema. The historical run_block.sh forces that pair. Do not use it for a new run. On 20 December a cold reader followed this runbook after an unannounced kill; its findings are in `evidence/runbook/cold_reader_20261220/gaps.md`.

**What the job does.** The feed drops CSV files into a landing folder. Every 5 seconds the job reads the new files and stores each event once in `raw_events`. It then adds the stored events to `scoreboard`. Lines it cannot count go to `quarantine_events` with a reason. The checkpoint is the job's list of files it has already read.

**Three rules**

1. **Never run `docker compose down -v`** without asking the owner. It deletes the database.
2. Never edit, rename or delete files in a landing folder, and never edit a checkpoint.
3. Never open or print `.env`. It holds the passwords.

## 1. Start, stop, check

### A1. Run this first in every new terminal

```bash
# A1
cd "$(git rev-parse --show-toplevel)" && test -f jobs/stream_events.py || { echo "Open the Lab 5B repository first"; false; }
export LANDING_DIR=./landing PGDATABASE=kloudkart        # the live pair; always change both together
LOGS=evidence/job_logs; mkdir -p "$LOGS"
db() { docker compose exec -T db psql -U kloudkart -d "$PGDATABASE" -v ON_ERROR_STOP=1 "$@"; }
CK=/opt/kloudkart/checkpoints/stream_events; [ "$PGDATABASE" = kloudkart ] || CK=${CK}_$PGDATABASE
```

A landing folder and its database are a **pair**. The checkpoint name follows the database name. If you run `docker compose up` without A1, the job can point at the wrong pair. Run A1 again in every command that starts a new shell. Some tools start a fresh shell for each command, and then the variables and the `db` function are gone.

**Changing to another pair:** run A5 first. A2 replaces the Spark container when the pair changes, and that kills any job running in it.

### A2. Start the containers

```bash
# A2
docker compose up -d
docker compose exec -T spark bash -c 'echo "database: $PGDATABASE, files in landing: $(ls $LANDING_DIR | wc -l)"'
```

Check that the database name is the one you set in A1. If the tables do not exist yet, run A3.

### A3. Create or update the tables (safe to repeat)

Stop the writer with A5 and confirm the pair. Apply the baseline migrations only to a one-minute database because they reset the settled_minutes view. Run A3 on a new database and after a migration is added. The writer requires 004 for extra columns, 005 for the file ledger and `sql/006_missing_event_id.sql` for missing IDs.

For an existing raw_events table, check for legacy blank IDs before upgrading.

```bash
db -XAt -c "SELECT count(*) FROM raw_events WHERE event_id IS NULL OR btrim(event_id, ' ' || chr(9) || chr(10) || chr(11) || chr(12) || chr(13)) = ''"
```

Require zero. On a brand-new database the error `relation "raw_events" does not exist` is expected: go on to the tables. On any other error, or a positive count, keep the writer stopped and escalate. Preserve the original pair and rebuild in isolation from retained inputs. Adding a counter cannot repair earlier duplicate decisions.

```bash
# A3
(set -e; for f in sql/0*.sql; do db -q -f - < "$f"; done; echo "Schema applied")
```

### A4. Start the job

```bash
# A4
if docker compose exec -T spark pgrep -f '[s]tream_events.py' > /dev/null; then echo "ALREADY RUNNING, not started"; else
  LOG=$LOGS/job_$(date -u +%Y%m%dT%H%M%SZ).log
  nohup docker compose exec -T spark bash -c 'spark-submit /opt/kloudkart/jobs/stream_events.py; rc=$?; echo "exit=$rc"; exit "$rc"' > "$LOG" 2>&1 < /dev/null &
  sleep 15; grep -E '^(started|batch)' "$LOG"
fi
```

You should see `started: database=...`, then one `batch N:` line for each batch. If there is no `batch` line yet, run A6 after 30 seconds: the first batch after a start is slower. Never run two jobs on one pair. When the job is running, start the alert for this pair (H1), so that a dead job is noticed without waiting for someone to report it.

### A5. Stop the job cleanly

```bash
# A5
(
  set -e
  docker compose exec -T spark bash -c '
    pattern="^python3 .*[s]tream_events.py"
    mapfile -t ids < <(pgrep -f "$pattern")
    if (( ${#ids[@]} == 0 )); then echo "Already stopped. Inspect the last log before proceeding"; exit 0; fi
    if (( ${#ids[@]} != 1 )); then echo "Multiple writers. Escalate"; exit 1; fi
    pid=${ids[0]}
    grep -Fzxq "PGDATABASE=$PGDATABASE" "/proc/$pid/environ" || exit 1
    kill -TERM "$pid" || exit 1
    for attempt in {1..120}; do
      if ! kill -0 "$pid" 2>/dev/null; then echo "Writer exited"; exit 0; fi
      sleep 1
    done
    echo "Timed out. Do not change pair or start another writer"; exit 1'
)
```

Confirm the database printed by A2 matches A1 before A5. Check the A4 log for this run and confirm A6 shows no writer. Stop on a timeout or error. The job finishes its current batch first. You should see `stopped` and `exit=0`. Files that land while it is stopped wait, and are read at the next start.

### A6. Check the job

```bash
# A6
date -u +%T; docker compose exec -T spark pgrep -af '^python3 .*[s]tream_events.py' || echo "JOB IS NOT RUNNING"
echo "newest landed file: $(ls -t "$LANDING_DIR" | head -1)"
grep -E '^(batch|stop|exit)|Error|Exception' "$(ls -t $LOGS/job_*.log | head -1)" | tail -5
db -f - < sql/verify_status.sql
```

## 2. Healthy or stuck

| What you see in A6 | Meaning | Do this |
|---|---|---|
| Last batch a few seconds after the newest file; `inserted` is most of `lines`; all checks `ok` | Healthy | Nothing |
| No new batches **and no new files** | Check that the writer is alive and that the feed should be active | Call whoever runs the feed |
| New files, no new batches, job running, and it was started within the last few minutes | Probably catching up. One batch of 200 files (15,832 lines) took about 9 s on 2 CPUs and 4 GB with an uncapped database (`evidence/routing/catchup_after_20261216T201504Z.txt`) | Wait 1 minute, then A6 again |
| New files, no new batches for 30 s, job running for longer than that | Stuck | Look at section 4 of A6 for a session waiting on a `Lock`. Then A5, A4 |
| `unexpected_columns` appears, or `truncated_row` jumps by most of a file's lines at once | The feed's columns changed | See below. Call the owner |
| `JOB IS NOT RUNNING`, log shows `COLUMN_NOT_DEFINED_IN_TABLE` or `"ingested_files" does not exist` | A file in `sql/` was not applied | A3, then A4 |
| `JOB IS NOT RUNNING`, log ends without `stopped` | Killed | Drill 1 steps |
| `JOB IS NOT RUNNING`, log shows an error and `exit=1` | A batch failed | Section 7, poison batch |
| `every_line_accounted_for` or `scoreboard_equals_raw_events` is `WRONG` | Lines lost or counted twice | A5, then call the owner. Do not repair by hand |
| **Batches keep coming, scoreboard frozen**, `inserted` near 0, `id_reused` is most of `lines` | Feed restarted with the same cohort | See below |
| Batches keep coming, `inserted` 0, `dup_id` is most of `lines` | Old files were re-sent | Nothing. Each event is still counted once |

**A frozen scoreboard on a healthy job.** The generator makes the same event ids every time it starts with the same cohort, but with new times. The job sees ids it already has with different content, so it sets the lines aside as `id_reused`. In a simulation of a restart, 26 of the second run's events would have been stored and 4,643 set aside as `id_reused` (`evidence/pipeline/restart_simulation_20261216T184345Z.txt`). Restarting the job or deleting the checkpoint does not help. Use a new pair (section 7).

**Files whose columns changed.** The documented line has 12 columns. The first line of a file is its header if its first 12 names are the documented names, in order; more names may follow. A line is counted only if it has as many fields as its file's header (12 when the file has no header), and at most 13.

| File | Line | What the job does |
|---|---|---|
| Header of 12 names | 12 fields | Counted |
| Header of 12 names | 13 fields or more | Set aside as `unexpected_columns` |
| Header of 13 names | 13 fields | Counted, using the first 12 fields. The 13th is kept in `raw_events.extra_value` |
| Header of 13 names | 12 fields | Set aside as `truncated_row`: shorter than its header |
| Header of 13 names | 14 fields or more | Set aside as `unexpected_columns` |
| Header of 14 names or more | any | Never counted: `unexpected_columns` if 14 fields or more, `truncated_row` if fewer |
| No header | 12 fields | Counted |
| No header | 13 fields or more | Set aside as `unexpected_columns` |
| Any | Fewer than 12 fields | Set aside as `truncated_row` |

In the rehearsal feed, 2 of 200 files had a header of 13 names (`ab_variant` last) and 13 fields on every line; the data lines pass the width check and still face all other checks. Set-aside lines are kept in full in `quarantine_events`, but they are not counted until the owner decides what to do. To see which files are affected:

```bash
# F1
db -c "SELECT source_file, reason, count(*) AS lines FROM quarantine_events WHERE reason IN ('truncated_row', 'unexpected_columns') GROUP BY 1, 2 HAVING reason = 'unexpected_columns' OR count(*) > 5 ORDER BY 3 DESC"
```

**Normal quarantine mix.** In the first 60 landed files (4,776 lines), 60 lines were quarantined: 26 `suspected_content_duplicate`, 12 `bad_event_time`, 11 `id_reused`, 10 `truncated_row` and 1 `invalid_purchase_quantity` (`evidence/pipeline/once_run_20261216T162120Z.txt`). A clear change in this mix means the feed changed.

## 3. Freshness alert

Every 10 seconds the monitor checks the oldest waiting file and the slowest newly completed file. The first successful scan establishes a baseline for historical completions. Run one monitor per pair with its own state file.

The synthetic test in `evidence/alert/completed_alert_20261218T105455Z.txt` detected a 35-second completion with no files waiting. Use `bash tests/check_completed_alert.sh` for this case. The historical run_demo scripts clear the Mailpit inbox and kill processes. Keep them for reference only.

| When | Email |
|---|---|
| The wait or completed_max exceeds **30 seconds** | one FIRING email |
| Still firing **10 minutes** after the last email | one STILL FIRING reminder, then every 10 minutes |
| Two consecutive checks have a readable database, wait at most 15 seconds and completed_max at most 30 seconds | one CLEARED email |
| Anything else | nothing, so it does not flap |

**How long after a breach it fires.** If the oldest waiting file stays outstanding above 30 seconds, the next successful poll should detect it within about 10 seconds, plus mail delivery time. For files committed between polls, completed_max uses the ledger timestamp recorded before commit. This gives a lower bound on time to queryability. Check measured latency separately. In the alert3 demonstration (job killed 08:02:01Z) the oldest file passed 30 s at about 08:02:31Z and the FIRING email went out at 08:02:36Z, **5 seconds after the breach**. The STILL FIRING reminder followed at 08:12:37Z. After the restart (D1 at 08:12:48Z, job started 08:12:52Z), the first check at 15 s or less was 08:13:17Z, and CLEARED went out on the second, at 08:13:27Z. These times are from the alert's own log; the demo log notes them up to 2 s later, when it polled (`evidence/alert/checks2_20261217T080024Z.txt`, `demo2_20261217T080024Z.txt`, `email2_*_20261217T080024Z.eml`). The earlier alert2 run, with the old subject wording, is kept in the files stamped `20261217T070642Z`.

Each number is a setting, not a constant: `ALERT_FIRE_ABOVE_S`, `ALERT_CLEAR_AT_S`, `ALERT_CLEAR_CHECKS`, `ALERT_REMIND_EVERY_S`, `ALERT_INTERVAL_S` (add `-e NAME=value` to H1). The first line of the alert log shows the values in use.

**The emails** go to the local mail catcher. Open <http://localhost:8025> to read them. Nothing leaves the machine, so someone has to have that page open until a real mail server is set up.

### H1. Start the alert (once for each pair, after A1)

```bash
# H1
docker compose --profile alerts up -d --no-deps mailpit
mkdir -p alert_state
docker compose run -d --rm --no-deps --user "$(id -u):$(id -g)" --name "freshness_$PGDATABASE" -v "$PWD/tools:/opt/kloudkart/tools:ro" -v "$PWD/alert_state:/state" \
  --entrypoint python3 spark /opt/kloudkart/tools/freshness_check.py --state "/state/$PGDATABASE.json"
```

### H2. Is the alert itself working?

```bash
# H2
docker logs --tail 5 "freshness_$PGDATABASE" || echo "THE ALERT IS NOT RUNNING: run H1"
```

You should see a line from the last 10 seconds. To stop it: `docker stop "freshness_$PGDATABASE"`.

### When the FIRING email arrives

- **Decision:** the data engineer on call acts. The analyst who watches the scoreboard gets the same email and stops using the latest minutes until the CLEARED email arrives.
- **Rejected alternative:** send the email to the analyst only. They can see the numbers are out of date but cannot restart the job.
- **Cost if wrong:** if nobody on call reads the inbox, the numbers stay out of date until someone notices; the reminder every 10 minutes is the only second chance.
- **What would change it:** a named owner from the client, or a real mail server or pager in place of the local mail catcher.

**Why these settings.** Only the 30 s threshold comes from the brief. The rest are my choices:

- **Check every 10 seconds.** For a sustained backlog the alert normally fires 30 to 40 s after the file landed, which keeps it near the target. Rejected: every 30 s, which could fire at 60 s. Rejected: every second, which increases query frequency and still misses some short breaches. A check reads the landing folder and one small query. Its cost was not measured (Assumption). Would change it: a stricter target, or a database that slows down with the check.
- **Clear at 15 s or less, on two checks in a row.** Normal lag is 3.5 to 6 s, so 15 s is well above normal. Two checks stop a single good reading from clearing an alert while the lag is still moving around 30 s. Rejected: clearing at 30 s, which would flap. Would change it: normal lag rising close to 15 s.
- **Reminder every 10 minutes while firing.** One email is easy to miss. Reminders at 10 minutes come before a long outage is forgotten and are rare enough not to be ignored (seen at 636 s in the alert3 run). Rejected: no reminder, and every minute. Would change it: a pager with its own repeat rule.

**First response, in order:**

1. Write down the UTC time. Run A1, then A6.
2. `JOB IS NOT RUNNING`: the log decides. No `stopped` and no error means it was killed: follow section 5. An error with `exit=1` means a batch failed: see section 7.
3. The job is running: use the table in section 2.
4. The email says `Database readable: NO`: run `docker compose ps`. If `db` is not running, run A2.
5. When the CLEARED email arrives, run the full proof (P0, catch up, A5, P2, A4).

### What this alert does not tell you

| Situation | Alert | Where you see it |
|---|---|---|
| The feed has stopped; no files are waiting | Stays off | A6: the newest landed file is old |
| The job is healthy, but every line is set aside | Stays off: the files were read. The scoreboard is frozen | A6: `inserted` near 0; then H3. See the limitation below |
| The alert program itself has stopped | No email | H2 |

### Limitation: a healthy job that sets every line aside raises no alert

The alert measures whether landed files have been **read**, not whether anything was **counted**. If the job reads every file but sets every line aside, the wait stays near 0 and no email is sent. The scoreboard is frozen all the same.

Observed in the alert1 demonstration: the same feed was sent again, and batch after batch had `inserted` 0 or 1 and `id_reused` equal to nearly every line. The alert stayed off throughout (`evidence/alert/demo_20261217T035408Z.txt`, `checks_20261217T035408Z.txt`).

**How you notice:** the analyst sees the scoreboard stop moving while files keep landing, or A6 shows batches with `inserted` near 0.

**First response, in order:**

1. Write down the UTC time. Run A1, then A6. The job is running and batches are finishing, but `inserted` is near 0.
2. Run H3. It shows, for the last 8 batches, which reason took the lines.

```bash
# H3
db -c "SELECT batch_id, processed_at::time(0) AS at, lines - headers AS lines, inserted, dup_id, id_reused,
       suspected_content_duplicate AS content_dup, unmapped_value AS unmapped, bad_event_time AS bad_time,
       truncated_row + unexpected_columns AS wrong_width, dup_quarantined
       FROM processed_batches ORDER BY processed_at DESC LIMIT 8"
```

3. Act by the largest column:

| Largest column | What it means | What to do |
|---|---|---|
| `dup_id`, `id_reused`, `content_dup` | The source is re-sending events already counted (a replay, or the same cohort run again) | Nothing in the job. The numbers are right. Tell the analyst the scoreboard is quiet because nothing new is arriving, and ask the data owner why the source is re-sending |
| `unmapped` | A new spelling of an event type or category | Tell the owner. The lines are in `quarantine_events` with the reason. Adding a spelling is a code change the owner decides |
| `bad_time` | A new time format | Same as `unmapped` |
| `wrong_width` | The file layout changed: a new or missing column (`data_findings.md` F-14) | Same as `unmapped`. Do not widen the rule in a hurry |

4. Do **not** restart the job or delete the checkpoint. Neither changes the outcome: the same lines would be set aside again.
5. Tell the analyst that the scoreboard is frozen even though no FIRING email arrived. Then run the full proof (P0, catch up, A5, P2, A4) to show that what was counted is right.

## 4. Proving the numbers

### P1. Quick proof, with the job running

Run A6. Both checks in its section 3 must be `ok`.

### P2. Full proof, with the job stopped

The order is always: P0, wait for catch-up (A6), A5, P2, A4.

For a read-only rehearsal on the two retained 78 rows/s benchmarks with idle writers, run `bash tests/check_runbook_pair.sh`. This checks cutoff coverage and final state. It does not exercise live recovery.

While the writer is running, capture a cutoff list in the same terminal. Keep the feed running. This list records files that must be present by the end of recovery. Run this block before A5. If already stopped, capture the list, restart the correct writer and let it catch up before stopping again.

```bash
# P0
CUTOFF="$LOGS/cutoff_${PGDATABASE}_$(date -u +%Y%m%dT%H%M%SZ).txt"
find "$LANDING_DIR" -maxdepth 1 -type f -name '*.csv' ! -name '.*' ! -name '_*' -size +0c -printf '%f\n' > "$CUTOFF" && test -s "$CUTOFF" && wc -l "$CUTOFF"
```

Require a successful P0 with a nonempty list. Let A6 show catch-up, then run A5. P2 reads the variable `CUTOFF` that P0 sets. If each command runs in a new shell, save the path after P0 (`echo "$CUTOFF" > "/tmp/cutoff_$PGDATABASE"`) and set it again before P2 (`CUTOFF=$(cat "/tmp/cutoff_$PGDATABASE")`). P2 uses the committed file ledger. Every nonempty file recorded at P0 must be present, including files containing only duplicates. Keep immutable, uniquely named inputs. Older databases without a complete file ledger need a separate source inventory.

```bash
# P2
(
  set -euo pipefail
  test -s "${CUTOFF:?Run P0 first}"
  snapshot=$(mktemp -d)
  trap 'rm -rf -- "$snapshot"' EXIT
  mkdir "$snapshot/files"
  db -XqAt -c 'SELECT source_file FROM ingested_files' > "$snapshot/committed"
  python3 - "$LANDING_DIR" "$CUTOFF" "$snapshot" <<'PYTHON'
from pathlib import Path
import shutil
import sys

landing, cutoff, snapshot = map(Path, sys.argv[1:])
expected = set(cutoff.read_text().splitlines())
committed = set((snapshot / "committed").read_text().splitlines())
missing = expected - committed
if missing:
    raise SystemExit(f"Cutoff incomplete. Missing {len(missing)} files, examples {sorted(missing)[:3]}")
for name in sorted(committed):
    if Path(name).name != name or not name.endswith(".csv"):
        raise SystemExit(f"Unexpected source name {name!r}")
    shutil.copy2(landing / name, snapshot / "files" / name)
print(f"Cutoff files {len(expected)}, committed files {len(committed)}")
PYTHON
  python3 -I tools/oracle.py "$snapshot/files" --lines |
    docker compose exec -T -e PGDATABASE="$PGDATABASE" spark python3 /opt/kloudkart/jobs/reconcile.py --final-state |
    tee "$CUTOFF.proof"
  grep -Fxq 'RESULT: PASS' "$CUTOFF.proof"
  echo "P2 complete"
)
```

Require exit zero, RESULT PASS and P2 complete. The committed file count that P2 prints can be higher than the cutoff count, because the job reads more files before A5. That is expected. Every cutoff file must be committed. A missing cutoff file means coverage is unproven. Check lag, source retention and checkpoint position. After any DIFF or execution error keep the job stopped and call the owner. P2 checks final state and unaccounted lines. It skips per-outcome batch totals. Resume with A4 only after the remaining drill checks pass.

## 5. Drill 1: the job was killed mid-batch

- **Decision:** keep the checkpoint and the tables, and restart.
- **Rejected alternative:** delete the checkpoint and read everything again. It gives the same numbers but takes longer and hides what was in flight.
- **Cost if wrong:** a batch lost or counted twice. P2 would show it.
- **What would change it:** the database was also lost or restored (section 8).

**Why it is safe.** A batch is stored in one database transaction, including its scoreboard changes and its row in `processed_batches`. A killed batch therefore stored everything or nothing. On restart the job repeats the unfinished batch with the same files, and skips it if it is already stored.

1. **Write down the UTC time.** Run A1. If the Spark container is down, run A2.
2. **Record what was in flight, before restarting.** Run D1.

```bash
# D1
{ date -u +%FT%TZ
  Q=$(docker compose exec -T spark cat $CK/metadata | sed 's/.*"id":"\([^"]*\)".*/\1/')
  S=$(docker compose exec -T spark bash -c "ls $CK/offsets | sort -n | tail -1"); C=$(docker compose exec -T spark bash -c "ls $CK/commits | sort -n | tail -1")
  echo "last batch started: $S; last batch finished: ${C:-none}"
  echo "files in batch $S:"; docker compose exec -T spark bash -c "cat $CK/sources/0/$S $CK/sources/0/$S.compact 2>/dev/null" | grep "\"batchId\":$S}" | sed 's#.*/\([^"/]*\)".*#  \1#'
  echo "batch $S stored in the database: $(db -qAt -c "SELECT CASE WHEN count(*) = 1 THEN 'yes' ELSE 'no' END FROM processed_batches WHERE query_id = '$Q' AND batch_id = $S")"
  echo "its lines in staging: $(db -qAt -c "SELECT count(*) FROM stg_events WHERE query_id = '$Q' AND batch_id = $S")"
} | tee "$LOGS/inflight_$(date -u +%Y%m%dT%H%M%SZ).txt"
```

| D1 shows | What was in flight |
|---|---|
| Started is higher than finished, stored `no` | Batch N, with the files listed. None of it was counted. It will be done again in full |
| Started is higher than finished, stored `yes` | Batch N was counted, but the job died before noting it. It will be skipped |
| Started equals finished | Nothing. The job died between batches |

**Why did it die?** The log usually cannot say. Run `docker compose ps` and look at how long the Spark container has been up, then read the last lines of the job log. If the container restarted, something took the whole container down. If the container is unchanged and the log just stops, a process was killed from outside, and the cause may stay unknown. Write down what you saw.

3. **Identify surviving processes.** Run D2. If any remain, inspect their command and database. Use A5 for a confirmed writer. Escalate any orphan JVM or ambiguous PID to the owner before restarting.

```bash
# D2
docker compose exec -T spark pgrep -af '[s]tream_events.py|[p]yspark' || echo "No match or container unavailable. Confirm with docker compose ps"
```

4. **Start the job** with A4 once no old writer remains. For an unfinished batch expect the same batch ID. A committed retry logs already processed, skipped. Between batches expect the next new batch when files arrive.

5. **Wait until it has caught up:** in A6, the last batch is a few seconds after the newest file.
6. **Prove it.** Run P0, wait for catch-up, then A5, then P2, then A4. The scoreboard stands still for about 30 seconds while the job is stopped, so a FIRING email may arrive. That is expected, and CLEARED follows after A4.
7. **Write down** the UTC time of recovery, the D1 output and the P2 result.

**How to say it:** "The job died at [time] during batch [N], which held [files]. None of that batch had been counted. After the restart it was read again in full. The check found nothing missing and nothing counted twice."

## 6. Drill 2: the scoreboard must count differently

- **Decision:** stop the job, build `scoreboard_v2` from `raw_events`, check it, switch in one transaction, and restart on the **same checkpoint**.
- **Rejected alternative:** change the job and let the old table carry on. Old and new counts would be mixed in one table.
- **Cost if wrong:** the scoreboard shows wrong counts until it is rebuilt. `raw_events` is not touched, so it can always be rebuilt.
- **What would change it:** the new rule needs data that `raw_events` does not hold, such as quarantined lines.

**Is a new checkpoint needed? No, for our design.** The brief says the job cannot restart from its existing checkpoint. That is true when Spark keeps the running counts, because they are saved in the checkpoint. Here the counts are in PostgreSQL, and the checkpoint only lists files already read. Keeping it means no file is skipped or read twice. A new checkpoint would also be safe while the database is intact, but it reads every file again for no gain.

**If the instructor requires an incompatible checkpoint**, stop the writer and preserve the old checkpoint, code, source inventory and database boundary together. Document the old query ID and last committed batch. Rehearse the new query in a separate pair using complete retained input, a fresh checkpoint and empty target tables. Apply the requested grouping to the writer, reader and independent proof. For Spark-managed state, explicitly rebuild that state from retained inputs. Replaying only into populated deduplication tables may suppress the history needed to initialise state. Record the new query ID. Compare the same cutoff on both sides and check every new group against raw events before switching readers. Prove a further live batch, run P0 through P2 and verify both sides of the cutover. Keep the old pair for rollback. The December rehearsal does not prove this route.

1. **Write down the UTC time.** Run A1, then A5. Files keep landing and wait.
2. **Write the new rule as SQL.** This example counts per 5 minutes. Change the lines marked `RULE`. Keep the column names so that readers' queries still work. Create the directory with `mkdir -p drills` before saving both files. The examples below apply only to additive event counts.

Create `drills/scoreboard_v2_build.sql` from this block (it is not in the repository, and not in `sql/`: A3 runs every `sql/0*.sql`, so a file there would run on the next A3 or on any new database)

```sql
-- scoreboard_v2_build
\set ON_ERROR_STOP on
SELECT to_regclass('scoreboard_v1') IS NULL AS migration_required \gset
\if :migration_required
BEGIN;
DROP TABLE IF EXISTS scoreboard_v2;
CREATE TABLE scoreboard_v2 (
    minute     timestamptz NOT NULL
        CHECK (minute = date_bin('5 minutes', minute, timestamptz '2000-01-01 00:00+00')),  -- RULE; stops old code writing here
    category   text        NOT NULL,
    event_type text        NOT NULL,
    n          bigint      NOT NULL,
    PRIMARY KEY (minute, category, event_type)
);
INSERT INTO scoreboard_v2
SELECT date_bin('5 minutes', event_time, timestamptz '2000-01-01 00:00+00'), category, event_type, count(*)  -- RULE
FROM raw_events GROUP BY 1, 2, 3;
COMMIT;
\endif
```

Create `drills/scoreboard_v2_switch.sql` from this block (not in the repository).

```sql
-- scoreboard_v2_switch
\set ON_ERROR_STOP on
SELECT to_regclass('scoreboard_v1') IS NULL AS migration_required \gset
BEGIN;
\if :migration_required
LOCK TABLE raw_events IN SHARE MODE;
DO $$ BEGIN
    IF (SELECT coalesce(sum(n), 0) FROM scoreboard_v2) <> (SELECT count(*) FROM raw_events) THEN
        RAISE EXCEPTION 'scoreboard_v2 does not equal raw_events; not switched';
    END IF;
END $$;
ALTER TABLE scoreboard    RENAME TO scoreboard_v1;
ALTER TABLE scoreboard_v2 RENAME TO scoreboard;
\endif
-- The view must be recreated: after a rename it would keep reading the old table.
CREATE OR REPLACE VIEW settled_minutes AS
SELECT DISTINCT minute, minute + interval '35 minutes' AS settled_at      -- RULE: bucket length + 30 minutes
FROM scoreboard
WHERE minute <= now() - interval '35 minutes';                            -- RULE
COMMIT;
```

3. **Change the same rule in the code,** in two places: `MOVE_SCOREBOARD` in `jobs/routing.py`, and section 3 of `jobs/reconcile.py` ("scoreboard = raw_events"). For the example, replace `date_trunc('minute', event_time)` with `date_bin('5 minutes', event_time, timestamptz '2000-01-01 00:00+00')` in both.

   If the new measure cannot be added up, such as distinct sessions, `n = b.n + excluded.n` is wrong. Recount the affected buckets from `raw_events` instead.

4. **Build it and check it. Nothing a reader sees has changed yet.**

```bash
# E1
mkdir -p drills
db -q -f - < drills/scoreboard_v2_build.sql
db <<'SQL'
\echo 'total in v2, in the old scoreboard, in raw_events: all three must match'
SELECT (SELECT sum(n) FROM scoreboard_v2) AS v2, (SELECT sum(n) FROM scoreboard) AS old, (SELECT count(*) FROM raw_events) AS raw;
\echo 'rows that differ between v2 and the old scoreboard added up to the new rule: must be 0'
SELECT count(*) FROM (
  SELECT minute, category, event_type, n::numeric FROM scoreboard_v2) a
FULL JOIN (
  SELECT date_bin('5 minutes', minute, timestamptz '2000-01-01 00:00+00') AS minute, category, event_type, sum(n) AS n  -- RULE
  FROM scoreboard GROUP BY 1, 2, 3) b USING (minute, category, event_type)
WHERE a.n IS DISTINCT FROM b.n;
SQL
```

   If either check fails, do not switch. Undo the code change, run A4, and the old scoreboard carries on. The second check only works when the new rule can be added up from one-minute counts. For any other rule, such as a split by city, replace it with a query that counts `raw_events` in a different way.

5. **Switch, then start the new code.** Run E2, then A4.

```bash
# E2
db -q -f - < drills/scoreboard_v2_switch.sql && echo "switched at $(date -u +%FT%TZ)"
```

6. **Prove no gap and no double count.** When the job has caught up, run P0, wait for catch-up, then A5, P2 and E3. Confirm the new writer processes fresh files after the switch. Resume with A4 only after every check passes.

```bash
# E3
db <<'SQL'
\echo 'Check continuity within each query. This cannot prove source coverage. Use P0 and P2'
SELECT query_id, min(batch_id) AS first, max(batch_id) AS last, count(*) AS batches FROM processed_batches GROUP BY 1;
\echo 'counted since the switch = stored since the switch'
SELECT (SELECT sum(n) FROM scoreboard) - (SELECT sum(n) FROM scoreboard_v1) AS counted,
       (SELECT count(*) FROM raw_events) - (SELECT sum(n) FROM scoreboard_v1) AS stored;
SQL
```

7. Keep `scoreboard_v1` until the owner agrees to drop it.

**Rollback after the switch.** Stop the writer. Keep both versions. The example scripts skip the build and swap when scoreboard_v1 exists. Do not reuse them unchanged. Build a fresh one-minute table under a new name from all raw_events using the original grouping. Compare every group and total. In one transaction lock out writers, verify again, archive the current table under an unused name, promote the rebuilt table and restore the original 31-minute settled_minutes view. Restore the matching writer and reconciliation code. Verify a new batch and run P0 through P2. Escalate if the old state or inputs cannot be reconstructed. This rollback has not been rehearsed.

## 7. Other situations

**Poison batch.** One bad line can break a database rule (a `CHECK` violation). The whole batch is undone, the job stops with `exit=1`, and each restart fails on the same batch.

1. Find the error in the log: `grep -E 'psycopg\.errors|DETAIL' "$(ls -t $LOGS/job_*.log | head -1)" | sort -u`
2. If it names `scoreboard`, the wrong version of the job is running, for example the old code after drill 2. Put the right version back and run A4. Otherwise `DETAIL` shows the failing row. Find its file and line number in `stg_events`, where the batch's lines still are.
3. The fix is in the code: the line must go to quarantine with a reason. Call the owner, then run A4.
4. Do not delete the file or the checkpoint, and do not remove the database rule. The other files in the batch wait safely.

**Never reuse a database name.** The checkpoint name comes from the database name. A new database under an old name gets the old checkpoint, so the job thinks it has read everything and the tables stay empty.

**Send a feed again**

- *Files that already landed:* `python3 event_generator.py --cohort cohort_1 --out "$LANDING_DIR" --replay <folder>`. They land under new names and add nothing to the counts.
- *A new run of the same cohort:* it needs a new pair. In A1, set a folder and a database name that have never been used, then:

```bash
# N1
mkdir -p "$LANDING_DIR"
docker compose exec -T db psql -U kloudkart -d kloudkart -c "CREATE DATABASE $PGDATABASE"
```

  The folder may already exist if the feed started first; `mkdir -p` accepts that. Then run A2, A3 and A4, and start the feed with `--out "$LANDING_DIR"`.

**Copying landing files.** Always use `cp -p`. It keeps the file's time, which the job uses as the landing time. Without it, events look late and a reused id can go to the wrong event. When copying into a folder the job is reading, copy to a name ending in `.tmp`, then rename it to `.csv`, so the job never reads half a file.

## 8. When it is safe to delete a checkpoint or roll back a table

Deleting a checkpoint is the owner's decision. Record the reason. The first and third rows were tested with 200 files (`evidence/runbook/claims_20261216T191629Z.txt`); the others follow from the design and were not tested.

| Situation | Safe? | Why |
|---|---|---|
| Delete the checkpoint; database and all landed files intact | **Only after an archived copy and verified source inventory** | Every file is read again. Stored events are recognised, so the counts do not move. The batch counters do grow, so use P2 |
| Delete the checkpoint; some landed files are gone | **Preserve the checkpoint** | Stored events stay. P2 can no longer cover the missing files |
| Database lost or emptied; checkpoint kept | **NO, data is lost** | The job skips files it has already read, so their events never come back. Preserve the old checkpoint. Replay into a fresh pair from complete retained inputs |
| Database restored from an older backup; checkpoint kept | **NO, data is lost** | Events stored after the backup are missing, and their files are skipped. Preserve the checkpoint. Use a compatible backup pair or rebuild from all retained files with a fresh checkpoint |
| Roll back or rebuild `scoreboard` only | **Yes, with the job stopped** | It can always be rebuilt from `raw_events`, as in section 6 |
| Roll back `raw_events`, `quarantine_events` or `processed_batches` alone | **NO** | The tables no longer agree with each other or with the checkpoint |
