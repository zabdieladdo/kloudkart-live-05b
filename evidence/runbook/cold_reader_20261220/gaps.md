# Cold-reader rehearsal of runbook.md, 20 December 2026

A rehearsal, not an instructor drill. The reader was a new Claude Code session given only `runbook.md`. It was told not to read the README, the post-mortem, `evidence/`, the ADRs or the findings. Clone of commit `ec67017`, pair `landing_cold1` / `kloudkart_cold1`, a 15-minute `cohort_1` feed already landing. The facilitator killed the job at 12:17:24Z with `pkill -KILL -f '[s]tream_events.py|[p]yspark'` (time in `kill_time.txt`) and then reported that the scoreboard had stopped. The reader's own record is `runbook_cold_notes.md`.

Outcome: the reader restarted the job 37 s after the kill. The full proof passed at 12:19:04 (P2: 238 files, 17,206 raw events, 1,626 quarantine rows, 399 scoreboard groups, 543 late arrivals, none missing or unexpected) and the job resumed at 12:19:08.

| # | Step | What was wrong or unclear | Change to runbook.md |
|---|---|---|---|
| 1 | N1 | `mkdir "$LANDING_DIR"` failed with `File exists` because the feed had already created the folder. | Use `mkdir -p`, and say the folder may already exist if the feed started first. |
| 2 | A3 | The pre-check printed `relation "raw_events" does not exist` on a new database, and the text says to escalate on an error. | Say that this error is expected on a brand-new database. Any other error, or a positive count, still stops the writer. |
| 3 | A1 | A1 must be repeated in every command when each command starts a new shell. | Say so. |
| 4 | P0, P2 | P2 needs the cutoff path that P0 printed, and a new shell does not keep it. | Say to save the path and set `CUTOFF` again before P2. |
| 5 | P0, section 4 | Section 4 says to run P0 before A5. Section 5, step 6, gives the full order. | State the order in section 4 as well: P0, wait for catch-up, A5, P2, A4. |
| 6 | D1 | Nothing says how to look for why a job died. The log simply stops. | Add: check `docker compose ps` for the Spark container's uptime, and the log tail. Say that a kill from outside leaves no trace and the cause may stay unknown. |
| 7 | A4, H1 | The alert (H1) is a separate step and was not started at bring-up. A dead job was noticed only because a person said so. | Add a pointer after A4: start the alert (H1) for this pair. |
| 8 | P2 | P2 reported 238 cutoff files and 242 committed files. The runbook does not say why they differ. | Add: the job reads more files before A5, so committed can be higher. Every cutoff file must be committed. |

Not a gap: the runbook calls section 5 "Drill 1" in some places and "the job was killed" in others. The reader followed it without trouble.

Not tested: a human reader; a kill during a batch (batch 15 had started and finished before this kill); the alert detecting this kill; a lost Spark container; a restored database.
