# Faster backlog processing after an outage

The warm median for one 200-file batch fell from 38.06 s to 9.04 s on 2 CPUs and 4 GB with uncapped PostgreSQL. These figures exclude service startup and outage time.

## The problem it solves

After the job has been down, the files that landed meanwhile are read as one large batch. In a 10-minute rehearsal run (200 files, 15,832 lines) that catch-up batch took **38.06 s** (warm median). Almost all of it was one database statement: route and store took 30.72 s (`evidence/routing/catchup_before_20261216T201117Z.txt`).

The original batch alone took longer than the 30-second freshness target. Files that landed during an outage had already been waiting before processing began.

The cause was found with EXPLAIN ANALYZE (`evidence/routing/explain_before_20261216T201002Z.txt`):

- The statement that inserted new events also marked their lines as `inserted` in the same statement.
- To do that it joined the RETURNING rows back to the batch.
- PostgreSQL estimated **3** rows for that set, whatever the batch size. It chose a row-by-row join for the 15,270 rows really inserted: 44.47 s, and 14.6 million temporary blocks read.

## What I built

The marking step is a separate statement, `MARK_STORED` in `jobs/routing.py`. It runs after the insert, so PostgreSQL plans it with the real row count (`evidence/routing/explain_after_20261216T201502Z.txt`). Nothing else changed:

- the outcomes are the same;
- reconcile passed on every run, before and after;
- the 60-file and 200-file contents are unchanged.

Measured on the same 200 files (15,832 lines, 1.75 MB) as one batch, from an empty database each run. Container limits: Spark 2 CPU / 4 GB, PostgreSQL no limit. CPU: 100% = one core, sampled about once a second over the whole run, job start included.

| | Before | After |
|---|---|---|
| Whole batch, cold | 38.90 s | 7.52 s |
| Whole batch, warm median of 3 | **38.06 s** (37.79 / 38.06 / 38.66) | **9.04 s** (8.21 / 9.04 / 9.25) |
| Route and store, warm median | 30.72 s | 0.90 s |
| Read and stage (Spark), warm median | 7.48 s | 8.14 s |
| Spark CPU, median / max | 0.6–0.9% / 198–205% | 179–188% / 197–205% |
| PostgreSQL CPU, median / max | 99.4–99.8% / 106–108% | 0.3–0.7% / 42–85% |
| Spark memory, peak | 1,272–1,575 MiB | 1,067–1,504 MiB |
| PostgreSQL memory, peak | 199–200 MiB | 185–202 MiB |
| Reconcile | PASS, all 4 runs | PASS, all 4 runs |

Sources: `evidence/routing/catchup_before_20261216T201117Z.txt`, `evidence/routing/catchup_after_20261216T201504Z.txt` (per-second samples in the matching `.csv` files).

Before, PostgreSQL held one core at 100% while Spark waited. After, the work is back in Spark's parsing, and PostgreSQL is nearly idle.

## What it is worth to Nana

- **The same 200-file backlog took 29.02 seconds less to process.** This is the difference between warm medians. It excludes outage and restart time. We did not measure a 29-second reduction in end-to-end recovery.
- **The controlled outage provides a separate recovery measurement.** In the alert3 demonstration, the job was killed at 08:02:01Z and started again at 08:12:52Z: down for 10 min 51 s (`evidence/alert/demo2_20261217T080024Z.txt`, `checks2_20261217T080024Z.txt`).
  - 215 files were waiting at the last check before the restart (08:12:47Z).
  - The first check with every file read was 08:13:17Z, 25 s after the start command, JVM start-up included.
  - The alert cleared at 08:13:27Z, 35 s after the start command.
  - The monitor still saw 222 files waiting at 08:13:07Z and none at 08:13:17Z. The observed backlog cleared between those polls, 15 to 25 seconds after A4. Files that waited through the outage still breached the landing-to-queryable target.
- **The load test provides context.** At 128 times the normal rate the slowest batch was 11.39 s, and the job was close to its two-core limit. This run alone cannot isolate the effect of the change (`evidence/load/summary_table_20261217T052329Z.md`).
- **Recovery scope.** Larger backlogs may need multiple batches. The default limit is 1,000 files per trigger. Verify recovery separately during the instructor drills.

## What it cost

- **Code:** one statement split in two (`STORE_NEW` and `MARK_STORED`), plus one extra statement per routing round.
- **Small batches lost nothing.** Route and store for a 20-row warm batch was 0.031 s before and 0.020 s after (`evidence/latency/summary_20261216T185847Z.txt`, `evidence/latency/summary_20261217T041343Z.txt`).
- **Checks added:**
  - `tools/explain_routing.py` runs a batch's routing statements under EXPLAIN ANALYZE, prints a time per statement and the plans of those over 0.5 s, then rolls back. Its output is in `evidence/routing/explain_*`.
  - The test suite reruns the 60 files in one batch and in batches of 7 (TEST 1, TEST 2).
- **Time:** Approximately 1 hour (estimated, not timed), covering diagnosis, implementation and testing. (evidence/routing/).
- **Not covered:** the plan check runs on demand, not on every batch. A different statement could regress the same way unnoticed until a catch-up is slow.
