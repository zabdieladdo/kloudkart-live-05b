Recovery rehearsals, 16–18 and 20 December 2026 — no instructor drill took place

## 1. Scope and outcome

Only rehearsal databases were affected. Nana's figures were unchanged. The 16 December restart and scoreboard switch passed their immediate checks. The final check failed on one missing quarantine record. The alert rehearsal and both later recovery checks passed. On 20 December a cold reader followed the runbook after an unannounced kill and the recovery proof passed.

The timelines report observed UTC times to the second. Elapsed times are calculated from the logs. Times for P2, E1 and E2 are the times the block started, not the times it finished. Alert times on 17 December come from the monitor log. Section 6 gives our interpretation. Section 7 proposes work and estimates effort.

## 2. Timeline (UTC)

### 16 December — job interruption and scoreboard change

The ten-minute feed wrote 15,639 rows in 200 files to landing_rb1, paired with kloudkart_rb1.

| UTC | Observed event |
|---|---|
| 19:18:16 | First SIGKILL landed between batches. All 14 batches that started had finished. |
| 19:18:24 | A6 showed exit=137. D1 recorded the state before cleanup. |
| 19:18:34 | D2 cleared the old job. |
| 19:18:36 | A4 issued the restart command. |
| 19:18:55 | Second SIGKILL interrupted a batch. The log showed 17 starts and 16 finishes. |
| 19:19:07–19:19:10 | D1 recorded state at 19:19:07, D2 ran at 19:19:08 and A4 restarted the writer at 19:19:10. |
| 19:19:50 | P2 began after recovery and passed. |
| 19:20:26–19:20:30 | E1 rebuilt the five-minute scoreboard in scoreboard_v2. E2 switched tables at 19:20:30. |
| 19:21:06 | P2 began after the switch and passed. |
| 19:27:26 | Final P2 began and failed. It expected 363 quarantine rows and found 362. The missing record was line 1, the header of events_000098_20261216T192148.csv. |
| 19:27:58 | Inspection identified two files with a thirteenth column, ab_variant. |

Sources include the [rehearsal transcript](evidence/runbook/rehearsal_20261216T191629Z.txt) and [extra-column analysis](evidence/runbook/extra_column_20261216T191629Z.txt).

### 17 December — freshness alert and restart

| UTC | Observed event |
|---|---|
| 08:02:01 | SIGKILL stopped the writer while files continued to arrive. |
| 08:02:36 | The monitor sent FIRING with 12 files waiting and 35.1 seconds of lag. |
| 08:12:37 | The monitor sent one reminder. |
| 08:12:47 | The last poll before recovery showed 215 files waiting. |
| 08:12:48 | Recovery began with D1. |
| 08:12:52 | A4 issued the start command. |
| 08:13:07 | The monitor still counted 222 waiting files. |
| 08:13:17 | The first clear check showed zero waiting files. |
| 08:13:27 | The second clear check showed one file waiting for one second. The monitor sent CLEARED. |
| 08:15:47 | P2 began and passed for all 280 files. All 21,515 expected raw events matched, with none missing or unexpected. |

Sources include the [monitor log](evidence/alert/checks2_20261217T080024Z.txt) and [recovery transcript](evidence/alert/demo2_20261217T080024Z.txt).

### 18 December — retained-data checks

The [retained-pair log](evidence/runbook/retained_pairs_20261218T115956Z.txt) records cutoff times in the filenames. These are recovery checks. No fault was injected.

| UTC cutoff | Database | Final-state result |
|---|---|---|
| 11:59:57 | kloudkart_load_spark_78 | 191 of 191 files, 13,895 raw events, 270 quarantine rows. Passed. |
| 11:59:58 | kloudkart_load_single_78 | 191 of 191 files, 13,860 raw events, 305 quarantine rows. Passed. |

Each database matched its own input with zero missing or unexpected rows. Final-state mode skips per-outcome batch totals.

### 20 December — cold-reader rehearsal of drill 1

A new Claude Code session had only `runbook.md`. It brought up a fresh pair, `landing_cold1` and `kloudkart_cold1`, while a 15-minute feed landed files. The facilitator then killed the job without warning. Reader times come from its own notes. The kill time comes from the facilitator's file.

| UTC | Observed event |
|---|---|
| 12:15:48 | A4 started the job on the new pair. The feed was already landing. |
| 12:17:21 | Batch 15 committed. |
| 12:17:24 | The facilitator sent SIGKILL to the job and its wrapper. |
| 12:17:47 | The facilitator reported that the scoreboard had stopped. A6 showed JOB IS NOT RUNNING with 220 files landed. |
| 12:17:55 | D1 showed batch 15 started and finished, stored, nothing in staging. D2 found no process. |
| 12:18:01 | A4 restarted the job with the same query ID. It continued from batch 16. |
| 12:18:43 | P0 recorded 238 files. |
| 12:18:57 | A5 stopped the writer. The log showed `stopped`. |
| 12:19:03 | P2 began. It passed at 12:19:04: 17,206 raw events, 1,626 quarantine rows, 399 scoreboard groups and 543 late arrivals, none missing or unexpected. |
| 12:19:08 | A4 resumed the job. At 12:19:38 it was running with 18,219 events stored. |

Sources include the [reader's notes](evidence/runbook/cold_reader_20261220/runbook_cold_notes.md) and the [kill time](evidence/runbook/cold_reader_20261220/kill_time.txt).

## 3. Detection

On 16 December, A6 showed exit=137 8 seconds after the first kill. D1 recorded the second interruption 12 seconds after the kill. That is the first recorded inspection, not a measured alert delay. The final P2 check found the missing header at 19:27:26.

On 17 December, the monitor sent FIRING 35 seconds after the kill. It checked every 10 seconds and fired when the oldest waiting file exceeded 30 seconds. The log establishes when the email was sent. We did not measure when a person read it.

On 20 December the facilitator's message reached the reader 23 seconds after the kill. The alert was not running: the runbook treats H1 as a separate step and the task did not ask for it. Detection was therefore by a person, not by monitoring.

## 4. Impact and duration

Only the rehearsal scoreboards fell behind. Nana's figures were unaffected.

- 16 December. The restart commands followed the kills by 20 and 15 seconds. The recovery proof began 55 seconds after the second kill and passed. These timings do not establish exactly how long the scoreboard was behind. The final check found one missing quarantine header. That discrepancy alone does not establish a lost purchase.
- 17 December. The writer was down for 10 minutes 51 seconds from the kill to A4. The first poll showing no backlog came 11 minutes 16 seconds after the kill. The alert cleared 10 seconds later. The final proof matched all 21,515 events.
- 18 December. Both checks passed without interrupting a live service.
- 20 December. Only `kloudkart_cold1` fell behind. The job was down for 37 seconds, from the kill to the restart command. The proof passed 100 seconds after the kill and the job resumed after 104 seconds. These timings do not establish how far behind the scoreboard was.

## 5. What the runbook got right and wrong

D1 preserved the evidence needed to distinguish a kill between batches from one during a batch. P2 caught a discrepancy that the earlier successful checks could not rule out. The [gap log](evidence/runbook/gaps_20261216T191629Z.md) records ten changes.

| # | What was unclear | Runbook response |
|---|---|---|
| 1 | A5 promised a message the operator did not see. | Show the stop and exit lines. The repeat check succeeded. |
| 2 | Changing pairs in A2 could replace the running container. | Stop the writer with A5 first. |
| 3 | A4 could finish its 15-second wait before the first batch appeared. | Check again with A6 after a minute. |
| 4 | A 41-second catch-up batch looked stuck. | Explain how to recognise catch-up. |
| 5 | Two files had an unfamiliar extra column. | Add F1 to identify affected files. |
| 6 | P2 accepted only PASS, and the final run ended in FAIL on one header line. | A known exception was added after the rehearsal, then removed once the width rule changed. P2 now requires a clean pass before the job resumes. |
| 7 | The proof paused scoreboard updates without warning. | Warn the operator before stopping the writer. |
| 8 | E1 assumed the new totals could be summed from minute counts. | Check other grouping rules against raw events. |
| 9 | A scoreboard error might identify no staging row. | Separate row-level failures from aggregate failures. |
| 10 | The section on deleting a checkpoint or rolling back did not say which cases had been tested. | Identify which cases had actually been exercised. |

The runbook let a reader who had never seen it diagnose the stop on 20 December, restart the job and pass the full proof without help. The [cold-reader gap log](evidence/runbook/cold_reader_20261220/gaps.md) records eight changes. The main ones: N1 failed because the feed had already created the folder, the commands assumed one persistent shell, the order of P0, A5 and P2 was stated in section 5 but not in section 4, and nothing said how to look for why a job died.

## 6. Contributing factors

The first kill missed the intended failure window because it landed between batches. A fixed wait also made slow progress hard to distinguish from a stalled job. The feed introduced a header shape the original procedure did not cover. Finally, no teammate had yet followed the runbook unaided, so assumptions about command output and safe restart order had gone untested.

How the 16 December failure ended. The oracle expected one quarantine row for the header of a 13-name file that the job had not stored. The width rule was changed on 17 December (commit b5670c7; [F-14](data_findings.md); [Test 8](evidence/pipeline/tests_20261217T074249Z.txt)). Test 8 checks the rule on fixtures. The oracle has since read the two real files ([width-rule record](evidence/findings/width_rule_20261217T075418Z.txt)), but the current job has not been run on them. That gap is action 1.

On 20 December the kill again landed between batches, so the in-flight case was not exercised. Alert H1 was not part of bring-up, so a dead job was noticed only because a person said so. The runbook cannot tell who or what killed a job from outside.

## 7. Follow-up actions

These are proposed owners and effort estimates in person-days.

| Owner | Action and completion check | Days |
|---|---|---|
| Data engineer | Replay the two original extra-column files through the current job in an isolated pair and compare the result with the oracle. Account for each header and event and keep a passing comparison. | 0.5 |
| On-call engineer | A cold AI reader followed the runbook on 20 December and recovered in 37 seconds. A human teammate has not. Have a teammate follow the runbook without coaching. Record unclear steps and repeat them after revision. | 0.5 |
| Pipeline maintainer | A mid-batch kill was shown once (17 starts, 16 finishes, proof passed). Repeat it twice more. Capture the last commit, interrupted batch and replay result each time, then reconcile raw events and scoreboard counts. Two of the three kills so far landed between batches, so aim the next ones inside a batch. | 0.5 |
| On-call engineer | Add H1 to bring-up. Repeat the cold test with the alert running and record the time from the kill to the email. | 0.25 |
| Platform engineer | Recreate the Spark container in an isolated pair and verify checkpoint recovery against the file cutoff. | 0.5 |
| Database administrator | Restore a backup in isolation, rebuild through the cutoff and compare every scoreboard group with raw events. | 1.0 |

## 8. What remains unproven

No instructor chose an unannounced failure time or supplied a checkpoint-incompatible change. The five-minute example does not establish that an incompatible checkpoint can be replaced safely. These runs also did not demonstrate recovery from a lost Spark container, a restored database or rollback after the switch. The 18 December checks used different databases and cannot close the 16 December discrepancy. Record the assigned drill separately when it occurs.

The 20 December reader was an AI session, not a teammate. It was told the symptom in advance, and the kill landed between batches.
