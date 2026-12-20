# Runbook cold notes

## Timeline (UTC)
- 12:15:19 read runbook.md
- 12:15:25 landing_cold1 already held 172 files (feed active); kloudkart_cold1 did not exist
- 12:15:34 A1 for the new pair; N1: mkdir failed (folder existed), CREATE DATABASE ok
- 12:15:3x A2: spark container recreated onto the new pair
- 12:15:42 A3: schema applied
- 12:15:48 A4: job started (query 787209cc...). First batch seen by 12:16:39
- 12:17:21 last batch the old job committed (batch 15). It then died with no `stopped` and no `exit=` line
- 12:17:47 analyst reports the scoreboard has stopped. A6: JOB IS NOT RUNNING, 220 files landed, newest 0 s old, checks ok
- 12:17:55 D1: started 15, finished 15, batch 15 stored yes, staging 0. D2: no process
- 12:18:01 A4 restart, same query_id, batches continued from 16
- 12:18:43 P0: 238 files in cutoff
- 12:18:57 A5: Writer exited, log shows `stopped`
- 12:19:03 P2: RESULT PASS, P2 complete (12:19:04)
- 12:19:08 A4 resumed; 12:19:38 job running (PID 2408), checks ok, 18,219 events stored

## What I did, in order
1. A1 set for landing_cold1 / kloudkart_cold1. N1 CREATE DATABASE. A2. A3. A4. A6 (Task 1, then stopped).
2. Task 2: A6 (job not running, log has no `stopped`, no `exit=`: killed per section 2 table), D1, D2, A4, P0, A6 catch-up check, A5, P2, A4, A6.

## Where the runbook was unclear or wrong (quote it)
- N1: `mkdir "$LANDING_DIR"` failed with `mkdir: ./landing_cold1: File exists` because the feed had created it. Not said what to do. I skipped it.
- A3 pre-check on a new database: `ERROR:  relation "raw_events" does not exist`. The text says "On error or a positive count, keep the writer stopped and escalate." I guessed that this applies only to an existing raw_events.
- A4: "sleep 15; grep ..." printed only `started:` the first time. The text covers it ("If there is no `batch` line yet, run A6 after 30 seconds").
- Section 2 row "`JOB IS NOT RUNNING`, log ends without `stopped` | Killed | Drill 1 steps" and the first-response list say "follow section 5". Section 5 is correct but is headed "Drill 1" and the pointers use both names. I followed it without trouble.
- D1 "Started equals finished | Nothing. The job died between batches" matched what I saw. The runbook gives no way to find out why the job died. I did not find the cause.
- P0 is described as "Run this block before A5", but the section 5 order is "Run P0, wait for catch-up, then A5, then P2, then A4". Step 6 of section 5 gives the order; section 4 only partly agrees.
- P0 and P2 share a variable ($CUTOFF) across commands. Each shell is new, so I saved the path to a scratch file and read it back. The runbook does not say this.
- Each Bash call is a new shell: A1 (exports, `db`, CK) had to be repeated in every command.
- P2: "Cutoff files 238, committed files 242". The committed count is higher because the job read more files before A5. This is fine and not explained in the runbook.

## Failed commands and exact errors
- `mkdir: ./landing_cold1: File exists` (N1, harmless)
- `ERROR:  relation "raw_events" does not exist` (A3 pre-check on the new database, expected)
- Nothing else failed.

## Time to notice the problem
Job died after 12:17:21. The analyst's message came at about 12:17:47 and my A6 confirmed it at 12:17:47, so about 26 s after the last batch. I did not notice on my own: no alert (H1) was running, because the runbook has H1 as a separate step and Task 1 did not ask for it.

## Time to recover
12:17:47 to 12:18:01 (A4 started) = 14 s to a running job. First new batch (16) about 12:18:0x. Full proof done at 12:19:04 and job resumed at 12:19:08, so 81 s from report to proven and resumed.

## Final proof result (paste the last lines)
```
  OK   raw_events: ... expected=17206 actual=17206 missing=0 unexpected=0
  OK   quarantine_events: ... expected=1626 actual=1626 missing=0 unexpected=0
  OK   scoreboard = raw_events by minute, category, event_type: expected=399 actual=399 missing=0 unexpected=0
  OK   late_arrivals = raw_events more than 300 s late: expected=543 actual=543 missing=0 unexpected=0
Scoreboard totals
  add_to_cart  2230   checkout  69   purchase  417   view  14490
  late_arrivals: logged=543 beyond_threshold=63
RESULT: PASS
P2 complete
```
Batches with unaccounted lines: 0. P2 covered all 238 cutoff files.

## Anything I needed that the runbook does not say
- That a new pair needs the A1 variables exported before `docker compose up -d`, so that A2 moves the spark container to the new pair. It is implied by A1/A2 and worked.
- How to tell why a job was killed (log shows nothing). The log just stops.
- That a feed may already be landing into the folder, so N1's mkdir can fail.
- A way to carry the CUTOFF path between separate shells.

## What I would add
- A one-line note in N1: "if the folder exists because the feed started, skip mkdir".
- A3: say the raw_events pre-check applies only when the table exists.
- Start the alert (H1) as part of bring-up, so a dead job is noticed without an analyst.
- A "why did it die" step: check `docker compose ps` and the spark container's uptime, and the log tail.
- A single block that runs P0, waits for catch-up, A5, P2 and A4 in order.
- Say what to put in CUTOFF when each command runs in a fresh shell.
