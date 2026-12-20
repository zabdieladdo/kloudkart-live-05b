# ADR-004: Spark is not justified at this volume; keep it for the trial because the lab requires it

- **Status:** Accepted
- **Date:** 2026-12-17
- **Decision owner:** Zabdiel Addo

## Context

Reviewed on 18 December 2026, when the direct test of projected growth (below) was added.

The brief asks whether this job needs Spark at all (Brief fact). The normal feed delivers about 26 rows a second (Observed, `evidence/load/summary_table_20261217T052329Z.md`). The brief asks for the system to be driven past tripling, and past a flash sale on top of that. A flash sale roughly doubles traffic (generator help text), so that is about 6 times the normal rate, or 156 rows a second.

Two engines were run through the same steps. Each step ran for 3 minutes, from an empty folder and a fresh database. Both engines ran in the same container, limited to 2 CPUs and 4 GB:

- **Spark:** the Spark Structured Streaming job as built (`jobs/stream_events.py`).
- **Single process:** one plain Python process, `tools/single_process_ingest.py`. It reads the files with the csv module, loads them with COPY, and runs the **same** routing code in the same single transaction. On the 60 test files it stored exactly the same contents as Spark (`evidence/pipeline/tests_20261217T034917Z.txt`, TEST 9).

Results ([L] = `evidence/load/summary_table_20261217T052329Z.md`). Each step planned ten canaries. A timeout gives a lower bound on latency. At 6,656 rows/s the Spark probe stopped after its third canary.

The [17 December rate table](../evidence/load/summary_brief_20261217T070346Z.md) separates requested rates from achieved landing and ingestion rates. These rates count physical lines, including headers and canaries. The 18 December test at 78 rows/s landed 80 lines/s for each engine. Spark ingested 80 lines/s during the feed and the single process ingested 78. Both drained in 0.8 s.

| Rate, rows/s (times normal) | Spark: worst canary | Spark CPU median / max | Single process: worst canary | Single process CPU median / max | PostgreSQL CPU max, Spark / single | Reconcile |
|---|---|---|---|---|---|---|
| 26 (1×) | 6.00 s | 4% / 199% | 4.75 s | 0% / 22% | 15% / 10% | PASS, both |
| 52 (2×) | 5.75 s | 4% / 198% | 4.75 s | 0% / 3% | 16% / 20% | PASS, both |
| 78 (3×), 18 December | 6.25 s | 8% / 202% | 4.75 s | 0% / 30% | 27% / 27% | PASS, both |
| 104 (4×) | 5.51 s | 6% / 200% | 4.76 s | 0% / 21% | 25% / 29% | PASS, both |
| 208 (8×) | 6.00 s | 8% / 197% | 4.76 s | 0% / 7% | 103% / 63% | PASS, both |
| 416 (16×) | 5.76 s | 10% / 206% | 4.76 s | 0% / 22% | 54% / 45% | PASS, both |
| 1,664 (64×) | 12.01 s | 93% / 202% | 5.77 s | 0% / 49% | 130% / 135% | PASS, both |
| 3,328 (128×) | **30.57 s**: 0.6 s over, 1 of 10 canaries; the other 9 were 2.3 to 26.3 s. 843 of 7,420 files waiting at feed stop, drain 27.6 s | 176% / 233% | 6.79 s | 0% / 101% | 236% / 187% | PASS, both |
| 6,656 (256×) | **at least 120 s**: canaries 1 and 2 took 31.54 and 70.55 s; canary 3 was not visible after 120 s, and canaries 4 to 10 were never sent. 8,262 of 14,798 files waiting at feed stop, drain 203.5 s | 189% / 246% | **46.87 s** | 0% / 97% | 261% / 692% | PASS, both |

Memory peaks: Spark 1,174 to 1,658 MiB, single process 22 to 25 MiB, PostgreSQL up to 1,684 MiB. The 17 December steps are in [L]. The 18 December comparison follows below.

### Direct test of projected growth

On 18 December each engine ran for three minutes with 2 CPUs and 4 GB. PostgreSQL had no CPU or memory cap. Both generators delivered 78 rows/s. Physical landed rates include headers and canaries. Each run used a fresh folder and database.

| Measure | Spark | Single process |
|---|---:|---:|
| Requested / landed / ingested rows per second | 78 / 80 / 80 | 78 / 80 / 78 |
| Median / maximum queryable latency, ten canaries | 3.13 / 6.25 s | 2.75 / 4.75 s |
| Peak job container memory | 1,285 MiB | 22 MiB |
| Files waiting at feed stop / after drain | 0 / 0 | 4 / 0 |
| Drain time | 0.8 s | 0.8 s |
| Physical lines / accepted events | 14,462 / 13,895 | 14,462 / 13,860 |

#### Why the accepted event counts differ

Both runs processed 191 files and 14,462 physical lines. Spark accepted 13,895 events and the single process accepted 13,860. Both reconciled with zero unaccounted lines.

Comparing the retained inputs showed that 91 events changed from accepted to suspected duplicates, while 56 changed in the opposite direction. This explains the net difference of 35 events.

Every changed outcome occurred at a corresponding position where only the timestamp differed. The generator uses a fixed cohort seed but obtains event timestamps from the clock. These timestamps participate in duplicate detection.

Both runs accepted 345 of 353 purchase candidates. Each recorded five duplicate IDs, one reused ID, one invalid timestamp and one invalid quantity.

**How to use these runs:** use them for capacity comparisons and shared-input integration tests for processing equivalence. Finance reconciliation remains unverified.

**Residual risk:** genuine repeated actions within the same second may be quarantined as suspected duplicates.

**Evidence:** evidence/benchmark/triple_volume_comparison_20261218T114607Z.txt

Sources are `evidence/load/spark_78_20261218T111948Z.txt` and `evidence/load/single_78_20261218T112520Z.txt`. The accompanying CSV files contain the individual measurements.

## Decision

**No.** A single process met the freshness target at today's rate and at three times that rate, so volume does not justify Spark. I keep Spark as the delivered pipeline because the lab requires it, and its checkpoint gives a replayable file source. The duplicate safety does not depend on the checkpoint. It comes from the batch and ingested-file tables and `ON CONFLICT` (ADR-001, ADR-002).

At 78 rows/s the single process used about 98% less peak job-container memory. It had four files waiting when the feed stopped and cleared them within the measured 0.8 s drain. For a new deployment I would use the simpler service with a five-second polling interval, a durable file ledger, transactional writes, automatic restart, reconciliation and freshness monitoring. Polling once per minute can leave a newly landed file waiting longer than 30 seconds before processing even starts. Keep the tested streaming service for the trial until the simpler service passes equivalent incident recovery and sustained-load tests.

**Queue decision, 18 December 2026.** Keep the folder feed for the trial. Revisit a queue if producers need independent buffering, multiple consumers or controlled replay. Require equivalent replay and recovery evidence before changing sources. The optional queue implementation was outside this test. It was tested separately on 20 December 2026: see [ADR-005](ADR-005-queue-swap.md).

## Alternatives considered

### Alternative A: Spark Structured Streaming, as built

- **How it would work:** the current job, with its checkpoint and micro-batches.
- **Why it is attractive:** it is what the course teaches. It scales to more machines if the feed ever outgrows one, and it comes with a checkpoint and a UI.
- **Why rejected:** as the client recommendation, the worst canary took longer and memory use was higher at every measured rate. The JVM takes 8 s to start, and the 2 cores were nearly full at 128 times the normal rate. Its checkpoint is a second record that must agree with the database (runbook section 8).

### Alternative B: a single plain Python process

- **How it would work:** `tools/single_process_ingest.py`, run as a service.
- **Why it is attractive:** faster at every step, 22–25 MiB peak memory, no checkpoint. Its record of read files is in the same transaction as the events, and it uses the same routing code.
- **Why rejected:** as the delivered pipeline, because the brief requires Spark Structured Streaming. It has only been run in tests and in this load test, never through a drill.

## Consequences

- **What this buys:** lower measured memory use with the same routing rules. Operating costs were not measured.
- **What this costs:** a second program to keep the same as the Spark job. The routing code is shared; the parsing is not.
- **What it costs the client if I am wrong:** a promotion could outpace ingestion, leaving the analyst with out-of-date counts. The short tests reconciled after draining. They cannot establish recovery under every failure.
- **What would make me revisit this:**
  - Traffic above 64 times today's (1,664 rows/s) for more than a few minutes. Another trigger is a database that holds months of events and gets slower to route into. Not measured: every step started from an empty database.
  - **When to reconsider.** No tested rate established a performance advantage for Spark. The first measured Spark miss was at 3,328 rows/s. The single process passed there and missed at 6,656 rows/s. These points bound failures on this machine. They do not identify the exact crossover or prove what extra capacity would buy. Reassess above 1,664 sustained rows/s and test distributed processing if one reader becomes the bottleneck while the database has headroom.
  - **When the decision changes.** At 3,328 requested rows/s the single process still met the target while Spark missed it. At 6,656 both missed. No tested rate justified switching to Spark for speed. Above 1,664 sustained rows/s I would repeat the comparison with a populated database and a full promotion window. I would switch for capacity only if Spark met the target and reconciled at a sustained rate where the single process failed.

## What this survives

- **Tripling plus a flash sale.** Assuming traffic doubles again gives 156 rows/s. The 104 and 208 rows/s tests bracket this estimate. Both engines held the target at those rates. Neither a 156 rows/s step nor a full two-hour promotion was measured.
- **Duplicate safety:** reconcile passed at every step for both engines. The largest was 1,212,798 lines for the single process at 256 times.
- **Not covered:** runs longer than 3 minutes; a full database; PostgreSQL with a CPU limit (it had none and used up to 6.9 cores); the probe's own queries, which add database load at high rates.