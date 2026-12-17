# ADR-004: Spark is not justified by Kloud Kart's volume

- **Status:** Accepted
- **Date:** 2026-12-17
- **Decision owner:** Zabdiel Addo

## Context

The brief asks whether this job needs Spark at all (Brief fact). The normal feed delivers about 26 rows a second (Observed, `evidence/load/summary_table_20261217T052329Z.md`). The brief asks for the system to be driven past tripling, and past a flash sale on top of that. A flash sale roughly doubles traffic (generator help text), so that is about 6 times the normal rate, or 156 rows a second.

Two engines were run through the same steps. Each step ran for 3 minutes, from an empty folder and a fresh database. Both engines ran in the same container, limited to 2 CPUs and 4 GB:

- **Spark:** the Spark Structured Streaming job as built (`jobs/stream_events.py`).
- **Single process:** one plain Python process, `tools/single_process_ingest.py`. It reads the files with the csv module, loads them with COPY, and runs the **same** routing code in the same single transaction. On the 60 test files it stored exactly the same contents as Spark (`evidence/pipeline/tests_20261217T034917Z.txt`, TEST 9).

Results ([L] = `evidence/load/summary_table_20261217T052329Z.md`). "Worst" is the slowest of 10 canary files.

| Rate, rows/s (times normal) | Spark: worst canary | Spark CPU median / max | Single process: worst canary | Single process CPU median / max | PostgreSQL CPU max, Spark / single | Reconcile |
|---|---|---|---|---|---|---|
| 26 (1×) | 6.00 s | 4% / 199% | 4.75 s | 0% / 22% | 15% / 10% | PASS, both |
| 52 (2×) | 5.75 s | 4% / 198% | 4.75 s | 0% / 3% | 16% / 20% | PASS, both |
| 104 (4×) | 5.51 s | 6% / 200% | 4.76 s | 0% / 21% | 25% / 29% | PASS, both |
| 208 (8×) | 6.00 s | 8% / 197% | 4.76 s | 0% / 7% | 103% / 63% | PASS, both |
| 416 (16×) | 5.76 s | 10% / 206% | 4.76 s | 0% / 22% | 54% / 45% | PASS, both |
| 1,664 (64×) | 12.01 s | 93% / 202% | 5.77 s | 0% / 49% | 130% / 135% | PASS, both |
| 3,328 (128×) | **30.57 s**: 0.6 s over, 1 of 10 canaries; the other 9 were 2.3 to 26.3 s. 843 of 7,420 files waiting at feed stop, drain 27.6 s | 176% / 233% | 6.79 s | 0% / 101% | 236% / 187% | PASS, both |
| 6,656 (256×) | **at least 120 s**: canaries 1 and 2 took 31.54 and 70.55 s; canary 3 was not visible after 120 s, and canaries 4 to 10 were never sent. 8,262 of 14,798 files waiting at feed stop, drain 203.5 s | 189% / 246% | **46.87 s** | 0% / 97% | 261% / 692% | PASS, both |

Memory peaks: Spark 1,174 to 1,658 MiB, single process 22 to 25 MiB, PostgreSQL up to 1,684 MiB. All steps are in [L].

## Decision

No. At Kloud Kart's volume Spark is not justified. The normal feed is about 26 rows a second. A plain single process, using the same routing code and the same duplicate checks, kept the 30 s target up to 64 times that rate (1,664 rows/s) and used 22 to 25 MiB of memory against Spark's 1,174 to 1,658 MiB. Spark reached the edge at 128 times (30.57 s, 0.6 s over on 1 of 10 canaries) and broke clearly at 256 times (at least 120 s). The single process broke at 256 times (46.87 s), where PostgreSQL, which had no container limit, was the limit. On throughput alone, a single process is enough up to at least 128 times today's traffic. That is a measurement claim, not a recovery claim: the single process has not been through a drill.

I keep Spark as the delivered pipeline because the lab requires it, and its checkpoint gives a replayable file source. The duplicate safety does not depend on the checkpoint. It comes from the batch and ingested-file tables and `ON CONFLICT` (ADR-001, ADR-002).

**Flip point.** Spark would pay for itself if reading and parsing the files became the bottleneck while PostgreSQL still had room, or if files had to be read on more than one machine. Neither was seen: the single process used almost no CPU (median 0%) at every step. Spark reached its own limit first, at about 3,300 rows/s, with its two cores nearly full (CPU median 176%). More Spark capacity would help between that rate and about 6,000 rows/s. Above that, PostgreSQL is the limit (peak 692% CPU), and more engine capacity would not help; a faster or partitioned database would. The 6,000 rows/s figure comes from one machine, one run per step and a PostgreSQL container with no limit.

## Alternatives considered

### Alternative A: Spark Structured Streaming, as built

- **How it would work:** the current job, with its checkpoint and micro-batches.
- **Why it is attractive:** it is what the course teaches. It scales to more machines if the feed ever outgrows one, and it comes with a checkpoint and a UI.
- **Why rejected as the client recommendation:** at every measured rate it was slower and used more memory. The JVM takes 8 s to start, and the 2 cores were nearly full at 128 times the normal rate. Its checkpoint is a second record that must agree with the database (runbook section 8).

### Alternative B: a single plain Python process

- **How it would work:** `tools/single_process_ingest.py`, run as a service.
- **Why it is attractive:** faster at every step, 22 MB of memory, no checkpoint. Its record of read files is in the same transaction as the events, and it uses the same routing code.
- **Why it is not the delivered pipeline:** the brief requires Spark Structured Streaming. It has only been run in tests and in this load test, never through a drill.

## Consequences

- **What this buys:** a smaller, cheaper system the client can run, with the same duplicate safety.
- **What this costs:** a second program to keep the same as the Spark job. The routing code is shared; the parsing is not.
- **What it costs the client if I am wrong:** at a rate between 128 and 256 times today's traffic, the single process falls behind. Numbers fall behind and the freshness alert fires. Nothing is lost or counted twice: reconcile passed at every step for both engines.
- **What would make me revisit this:** traffic above 64 times today's (1,664 rows/s) for more than a few minutes. Another trigger is a database that holds months of events and gets slower to route into. Not measured: every step started from an empty database.

## What this survives

- **Tripling plus a flash sale (156 rows/s):** both engines held it with a worst canary of 6 s or less (steps 4× and 8×).
- **Duplicate safety:** reconcile passed at every step for both engines. The largest was 1,212,798 lines for the single process at 256 times.
- **Not covered:** runs longer than 3 minutes; a full database; PostgreSQL with a CPU limit (it had none and used up to 6.9 cores); the probe's own queries, which add database load at high rates.