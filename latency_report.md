# Landed-to-queryable latency report

Run of 2026-12-17, 09:25 to 09:33 UTC, on commit `71cd96e` (the version measured on 17 December, SQL 001 to 005). Labels: Brief fact, Observed, Assumption, Open question. Evidence files share the stamp `20261217T092531Z`:

- [S] `evidence/latency/summary_20261217T092531Z.txt`: limits, figures per case, reconciliation, breakdown
- [C] `evidence/latency/canaries_20261217T092531Z.csv`: raw timestamps, one row per canary
- [D] `evidence/latency/stats_20261217T092531Z.csv`: CPU and memory samples
- [J] `evidence/latency/job_20261217T092531Z.log`: the job's batch and trigger lines
- [L] `evidence/load/summary_table_20261217T052329Z.md`: load-test steps, one row per step

## Target

**30 seconds** from a file landing to its rows being queryable in PostgreSQL. (Brief fact)

**Result:** all 14 canary files were queryable within 30 s. (Observed, [C])

| | 20 rows, 2.8 KB | 500 rows, 67 KB |
|---|---|---|
| Cold (1 run) | 9.25 s | not measured |
| Warm median, idle | 3.75 s (5 runs) | 3.75 s (3 runs) |
| Warm median, under the normal feed (26 rows/s) | 3.50 s (5 runs) | not measured |

The slowest run was the cold one, at 9.25 s. The slowest warm run was 6.25 s. Spark peaked at 1.97 cores and 1,317 MiB; PostgreSQL peaked at 0.22 cores and 1,664 MiB ([D]; see the PostgreSQL memory caveat).

**Under higher rates** (3 minutes per step, worst of 10 canaries; Spark used 1,174 to 1,658 MiB across the steps, and PostgreSQL peaked at 2.4 cores at 128 times; [L]): the target also held at 2, 4, 8, 16 and 64 times the normal rate. At 128 times (3,328 rows/s) it was at the edge: one canary of 10 took 30.57 s, 0.6 s over, and the other 9 took 2.3 to 26.3 s. It broke clearly at 256 times (6,656 rows/s). Canaries 1 and 2 took 31.54 and 70.55 s, canary 3 was not visible after 120 s, and canaries 4 to 10 were never sent, so the lag was at least 120 s. At feed stop 8,262 of 14,798 files were waiting, and they took 203.5 s to drain ([L]; see `decisions/ADR-004-is-spark-justified.md`).

The tested rates through 64 times normal met the 30 s target. At 128 times, one late canary means the target was missed.

**18 December follow-up.** With 2 CPUs and 4 GB per job container and uncapped PostgreSQL, all ten canaries at 78 rows/s were queryable within 6.25 s for Spark and 4.75 s for the single process. The respective maximum landing-to-ledger times of 12.88 s and 5.04 s end before transaction commit. Use the canaries for visibility. See [ADR-004](decisions/ADR-004-is-spark-justified.md) for both runs.

- **Decision:** report the target as met from a cold start at the normal rate, and after 3 minutes at each higher rate up to 1,664 rows/s, missed at 3,328 rows/s (one canary 0.6 s over), and broken at 6,656 rows/s.
- **Rejected alternative:** report it as met at every rate tested. At 3,328 rows/s one canary missed it by 0.6 s, and at 6,656 rows/s the lag was at least 120 s.
- **Cost if wrong:** in a promotion far above today's traffic, the scoreboard is more than 30 s old without warning, until the freshness alert fires, which takes 30 to 40 s of lag (30 s threshold, checked every 10 s).
- **What would change it:** runs longer than 3 minutes, a database already holding many days of events, or different hardware.

## Method

### Hardware / container spec

| Item | Value | Source |
|---|---|---|
| Host | i7-1165G7, 8 logical CPUs, 15 GiB visible to WSL2, kernel 6.18.58.1 | Observed, [S] |
| Spark container | `kloudkart-spark:4.1.3`, limit 2 CPU / 4 GiB, driver memory 2g, `local[2]` | Observed, [S], [J] |
| PostgreSQL container | `postgres:16`, no CPU or memory limit set | Observed, [S] |
| Job | 5 s trigger, 2 shuffle partitions, up to 1,000 files per batch | Observed, [J] |

### What was timed, from which event to which event

- **Start, "landed":** the canary file's modification time, read after the probe renamed it into the landing folder. Rename and modification time differed by 1 ms at most ([C]).
- **End, "queryable":** the first poll of a separate database connection that saw all of the canary's rows in `raw_events`, with the scoreboard row moved by the canary count. Polls ran every 250 ms. Both were first seen in the same poll in all 14 runs ([C]).
- **Latency:** end minus start, both on the same host clock.

### Runs, warm or cold, and which figure is reported

| Case | Runs | Description |
|---|---|---|
| Cold | 1 × 20 rows | First file after a fresh job start with a new checkpoint and an empty database |
| Warm idle, 20 rows | 5 | No other files landing |
| Warm idle, 500 rows | 3 | No other files landing |
| Under the normal feed | 5 × 20 rows | cohort_1 feed for 3 minutes: 60 files, 4,718 rows ([S]) |

- The reported figure is the median of the warm runs. Canaries landed 31 to 32 s apart, so that they covered the whole 5 s trigger cycle.
- CPU and memory come from `docker stats`, about once a second; 100% is one core.
- Afterwards every landed line was accounted for: 6,510 lines, 6,352 inserted, the same as the independent check. The total is higher than the feed's 4,718 rows because it also holds the 14 canary files and the header lines ([S]).

### How to reproduce

```bash
bash tools/run_latency.sh <new name>    # about 8 minutes; needs a name not used before; nothing else may use Docker
```

## Results

Seconds from landed to queryable. (Observed, [S])

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---|---|---|---|---|
| Cold, 20 rows | 1 | 9.25 | 9.25 | 9.25 | Yes |
| Warm idle, 20 rows | 5 | 3.75 | 6.25 | 6.25 | Yes |
| Warm idle, 500 rows | 3 | 3.75 | 5.75 | 5.75 | Yes |
| Under the normal feed, 20 rows | 5 | 3.50 | 5.75 | 5.75 | Yes |
| All warm idle | 8 | 3.75 | 6.25 | 6.25 | Yes |
| All not cold | 13 | 3.75 | 6.25 | 6.25 | Yes |

With this few runs, p95 is the worst run.

### CPU and memory during each case

(Observed, [S], [D])

| Scenario | Spark CPU median / max | Spark memory median / max | PostgreSQL CPU median / max | PostgreSQL memory median / max |
|---|---|---|---|---|
| Cold, 20 rows | 170.4% / 197.2% | 454 / 915 MiB | 0.8% / 7.3% | 1,655 / 1,658 MiB |
| Warm idle, 20 rows | 1.6% / 189.3% | 1,208 / 1,230 MiB | 0.6% / 7.8% | 1,656 / 1,664 MiB |
| Warm idle, 500 rows | 1.9% / 158.8% | 1,240 / 1,247 MiB | 0.5% / 16.1% | 1,656 / 1,661 MiB |
| Under the normal feed | 3.3% / 156.8% | 1,293 / 1,317 MiB | 1.2% / 22.2% | 1,656 / 1,661 MiB |

The idle medians are low because the samples include the gaps between batches. PostgreSQL's memory is 1,655 MiB here, against 173 to 183 MiB in the run at 04:13 (`evidence/latency/summary_20261217T041343Z.txt`). It did not grow during this run. Assumption: the server had since run the load test and still holds those databases in memory. Open question: not checked.

### Where the time goes in one warm run

Warm idle, 20 rows, run 3, the median run (3.75 s). Seconds. (Observed, [S], [J])

| Stage | Seconds | Share |
|---|---|---|
| Wait for the next trigger | 2.474 | 66% |
| Trigger start, including listing the folder | 0.101 | 3% |
| Read the file and copy rows to staging | 0.929 | 25% |
| Route rows and write them to the tables | 0.028 | under 1% |
| Commit | 0.004 | under 1% |
| Until the probe's next poll saw it | 0.216 | 6% |
| **Total** | **3.752** | |

## Before / after

Same method, same machine, same limits. Before: run of 2026-12-16 (`evidence/latency/summary_20261216T185847Z.txt`). After: this run, on code that since then counts files with an extra column, writes `ingested_files`, stores NULL for invalid view and cart quantities and runs the routing join as its own statement. Medians, seconds. (Observed)

| Query / stage | Before | After | Change |
|---|---|---|---|
| Cold, 20 rows | 9.50 | 9.25 | −0.25 |
| Warm idle, 20 rows | 3.50 | 3.75 | +0.25 |
| Warm idle, 500 rows | 3.75 | 3.75 | 0.00 |
| Under the normal feed | 3.25 | 3.50 | +0.25 |
| Read and stage, warm idle 20 rows | 0.749 | 0.929 | +0.180 |
| Read and stage, under the feed | 0.533 | 0.709 | +0.176 |
| Route and write, warm idle 20 rows | 0.031 | 0.021 | −0.010 |
| Spark memory, peak | 1,172 MiB | 1,317 MiB | +145 MiB |

Most of each latency is the wait for the next trigger, which depends on when the file lands, so a 1 s change in a median of 5 runs is within that spread. A middle run at 04:13 (`evidence/latency/summary_20261217T041343Z.txt`) gave 4.50 s for warm idle 20 rows, so the three runs gave 3.50, 4.50 and 3.75 s. The medians did not move in a consistent direction. The read-and-stage step is about 0.18 s slower than before in both cases it was compared. Open question: the cause. A likely one is the extra parse that finds lines with more than 12 fields, but it was not isolated. The routing change matters for large batches: one batch of 15,832 lines went from 38.06 s to 9.04 s (`evidence/routing/catchup_before_20261216T201117Z.txt`, `catchup_after_20261216T201504Z.txt`).

## Caveats

- **One cold run.** There is no spread for the cold figure. (Observed)
- **Cold excludes starting Spark.** From the start command to "started" took 8.9 s ([S]). The cold run's read-and-stage step took 5.5 s, against 0.7 to 0.9 s when warm, so the first batch after a start carries the start-up cost.
- **Polling adds up to 0.25 s** to each latency.
- **CPU samples about once a second** can miss short peaks.
- **The probe's own queries** are counted in the PostgreSQL CPU. At high load-test rates they scan a large table four times a second. (Observed in the code; their share was not measured.)
- **PostgreSQL has no container limit.** At 128 times the normal rate it peaked at 2.4 cores ([L]). On a machine where it shares the same 2 cores, the limit would come sooner. (Assumption)
- **The measured database was empty at the start.** The server also held the databases of earlier runs. Latency with many days of history in one database is not known. (Open question)
- **An earlier try failed.** `tools/run_latency.sh` applied only sql/001 to 003, so the job stopped at its first batch (`evidence/latency/summary_20261217T040428Z.txt`). The script was corrected before the runs that followed.
