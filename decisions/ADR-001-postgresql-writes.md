# ADR-001: Each micro-batch is staged in bulk, then stored in one PostgreSQL transaction keyed by its batch

- **Status:** Accepted
- **Date:** 2026-12-17
- **Decision owner:** Zabdiel Addo

## Context

The streaming job reads new files every 5 seconds and must write their rows to PostgreSQL 16. The brief and the project rules require that (Brief fact, CLAUDE.md "Pipeline rules"):

- A restart, a replay or a re-sent file adds nothing twice.
- The scoreboard moves only by rows that were really inserted.
- Malformed rows go to quarantine with a reason, rather than being silently dropped or causing the job to fail.
- There are batch writes only: no per-row inserts, no `collect()`, and no UDFs on the hot path.

Spark's file source and checkpoint provide at-least-once delivery of a micro-batch to `foreachBatch`. A batch can be handed over again after a crash with the same batch id ([Spark 4.1.3, Using foreach and foreachBatch](https://spark.apache.org/docs/4.1.3/streaming/apis-on-dataframes-and-datasets.html#using-foreach-and-foreachbatch)).

Spark's JDBC writer ([Spark 4.1.3, JDBC data source](https://spark.apache.org/docs/4.1.3/sql-data-sources-jdbc.html)) can append rows but does not directly support the required `ON CONFLICT ... RETURNING` operation or coordinate several application-level statements within one transaction.

The main requirement is therefore not simply to write events quickly. It is to ensure that accepted events, scoreboard counts and processing records remain consistent, even when a batch is interrupted or delivered again.

## Decision

I adopt a two-step approach for writing every micro-batch.

1. **Stage.** Spark appends the parsed lines in bulk to `stg_events`, an UNLOGGED table, through its JDBC writer: batch size 5,000, with batched inserts rewritten (`jobs/stream_events.py`, `sql/003_staging.sql`).

2. **Store.** One psycopg transaction (`jobs/routing.py`, `route_and_store`) does all of the following, or none of it:

   - Takes an advisory lock.
   - Claims `(query_id, batch_id)` in `processed_batches` with `INSERT ... ON CONFLICT DO NOTHING RETURNING`. If the claim returns nothing, the batch was stored before; its staging rows are cleared and nothing else is done.
   - Gives every staged line one outcome.
   - Inserts new events with `INSERT ... ON CONFLICT (event_id) DO NOTHING RETURNING`.
   - Moves the scoreboard by the RETURNING set only.
   - Logs late rows, writes quarantine and per-reason counts, records each file in `ingested_files`, and clears staging.
   - Commits.

### Staging and retry safety

Staging takes place before the final database transaction, so a failure after staging can leave staged rows behind even though nothing has been committed to the final tables.

Each staged line carries `query_id` and `batch_id`, and the staging table's primary key is `(query_id, batch_id, source_file, line_no)` (`sql/003_staging.sql`). Before a batch is staged, `write_batch` deletes any rows already held for that exact `(query_id, batch_id)` (`jobs/stream_events.py`, `CLEAR_STAGING`). A batch that is handed over again therefore replaces its own earlier rows and cannot leave a second copy. If that delete were ever missed, the primary key would make the second staging write fail loudly instead of counting twice. The routing transaction reads only its own batch's rows and deletes them when it commits (`jobs/routing.py`).

TEST 3 shows the result: a failure after staging stores nothing, and the retry produces the correct final result without counting the batch twice.

References: [PostgreSQL 16, INSERT ... ON CONFLICT](https://www.postgresql.org/docs/16/sql-insert.html#SQL-ON-CONFLICT), [RETURNING](https://www.postgresql.org/docs/16/dml-returning.html), [advisory locks](https://www.postgresql.org/docs/16/explicit-locking.html#ADVISORY-LOCKS), [UNLOGGED](https://www.postgresql.org/docs/16/sql-createtable.html#SQL-CREATETABLE-UNLOGGED).

- **Rejected alternative:** Spark's JDBC writer straight into `raw_events`, deduplicated by a unique key.
- **Cost if wrong:** A batch that fails halfway could leave events stored without the corresponding scoreboard changes, or the reverse. The reported figures would disagree with the stored events until reconciliation detected the difference.
- **What would change it:** A target that can apply the entire batch atomically and idempotently on its own, such as a table format with transactional merge, or a workload at which the additional staging operation prevents the system from meeting the 30-second freshness target.

## Alternatives considered

### Alternative A: Spark JDBC append straight into raw_events

- **How it would work:** `df.write.jdbc(..., "raw_events", mode="append")`, with a unique index on `event_id`.
- **Why it is attractive:** One step, no staging table and no second connection.
- **Why rejected:** A duplicate-key violation can fail a partition write, and retries do not resolve the underlying conflict. Nothing reports which rows were actually inserted, so the scoreboard cannot reliably move by those rows alone. The writer commits per partition, meaning a crash can leave part of a batch stored.

### Alternative B: Per-row inserts from the driver

- **How it would work:** `collect()` the batch and run one `INSERT ... ON CONFLICT ... RETURNING` per row.
- **Why it is attractive:** Simple to understand, with a RETURNING result for every row.
- **Why rejected:** It violates the project rules against `collect()` and per-row inserts. It also introduces driver-memory pressure and repeated database operations as batch sizes grow. The 200-file catch-up contains 15,832 lines in one batch (`evidence/routing/catchup_after_20261216T201504Z.txt`).

### Alternative C: Spark aggregates the scoreboard itself (stateful streaming)

- **How it would work:** A `groupBy(window)` aggregation in Spark, with an update or complete output mode.
- **Why it is attractive:** Removes the need for the current database-side aggregation logic.
- **Why rejected:** Spark's aggregation state would become a second representation of the accepted events beside PostgreSQL. Duplicate handling would need to be coordinated with that state, and deleting the checkpoint would remove the saved aggregation state.

  Keeping the accepted events and scoreboard changes within the same database transaction gives one authoritative place to determine which events have been counted. It also allows the scoreboard to be rebuilt from accepted raw events without depending on saved Spark aggregation state.

## Consequences

- **What this buys:**

  - The final database transaction leaves either the whole batch committed or none of its final changes committed. This was tested in `evidence/pipeline/tests_20261217T074249Z.txt`:

    - TEST 3: A failure after staging stores 0 raw events, 0 quarantined events, 0 scoreboard counts and 0 completed batches. The subsequent retry produces the correct result.
    - TEST 6: The job was killed with SIGKILL inside the transaction. The separate case where PostgreSQL committed but Spark had not recorded batch completion was recreated by removing the last commit file from the test's own checkpoint.
    - TEST 9: Recovery and replay behaviour were also tested for the single-process alternative.

  - The same committed batch delivered twice is skipped by the batch claim.

  - The scoreboard moves only by newly inserted events, rather than by every row received from the source.

  - Reconcile checks the stored rows line by line against the oracle and the scoreboard against `raw_events` (`jobs/reconcile.py`). It passed in the automated tests, at every load-test step (`evidence/load/`) and after all three alert demonstrations (`evidence/alert/`).

  - Staging is UNLOGGED and may be truncated following a PostgreSQL crash or unclean shutdown. It is temporary processing data rather than the authoritative record of accepted events. An unfinished batch must be staged again from its source files when processing resumes.

- **What this costs:**

  - Every incoming line is written to staging before routing. Accepted and quarantined records are then written to their corresponding final tables, introducing an additional database write operation.

  - The batch claim depends on Spark's query id and batch id. A new checkpoint gives a new query id, so after a checkpoint reset the files are read again. Previously accepted events are recognised by the duplicate-handling rules (ADR-002), but the batch counters grow. Reconcile `--final-state` exists for that case (`runbook.md`).

  - Reading and staging represent the largest part of the processing work after the trigger wait. The median read-and-stage duration for a warm 20-row batch was 1.131 seconds, compared with a median landed-to-queryable latency of 4.50 seconds. In the representative median run, waiting for the next trigger took 2.473 seconds, or approximately 55% of the total latency (`evidence/latency/summary_20261217T041343Z.txt`).

  - The additional staging operation is therefore a measurable cost, but it is not the largest contributor to normal-load landed-to-queryable latency.

- **What it costs the client if I am wrong:** If the batch claim, staging retry mechanism or final transaction contains a gap, an interruption could result in missing or duplicated events. This could cause the scoreboard to disagree with the stored events or understate genuine shopper activity. Reconciliation is required to detect such inconsistencies.

- **What would make me revisit this:** A reconciliation failure after a formal recovery drill, or a workload at which the route-and-store operation threatens the 30-second freshness target. The measured route-and-store duration was 0.020 seconds for a warm 20-row batch and approximately 0.9 seconds for a 15,832-line catch-up (`evidence/latency/summary_20261217T041343Z.txt`, `evidence/routing/catchup_after_20261216T201504Z.txt`).

## What this survives

| Event | Outcome | Evidence |
|---|---|---|
| Job killed with SIGKILL inside the transaction | Nothing from the interrupted transaction was committed; the restart reprocesses the batch | TEST 6, `evidence/pipeline/tests_20261217T074249Z.txt` |
| Database commit completed before Spark recorded batch completion — recreated by removing the last commit file from the test checkpoint | The batch claim recognises the committed batch and skips it on restart | TEST 6, same file |
| A statement fails after staging | No final changes are committed; retry produces the correct result without double counting | TEST 3, same file |
| Job killed mid-feed between batches, restarted 80 seconds later | Full proof (P2) passed | `evidence/alert/demo_20261217T035408Z.txt` |
| Job killed between batches, restarted approximately 11 minutes later | Full proof (P2) passed, with 21,517 accepted events | `evidence/alert/demo2_20261217T070642Z.txt` |
| Job killed between batches at 08:02:01 UTC, restarted 10 minutes 51 seconds later | Full reconciliation passed, with 21,515 accepted events | `evidence/alert/demo2_20261217T080024Z.txt` |
| 256 times the normal rate | Reconciliation passed for 1,212,651 lines, although the freshness requirement failed | `evidence/load/spark_6656_20261217T050730Z.txt` |
| Every file read again (single process, its file list emptied) | Nothing stored twice under the established duplicate rules (ADR-002); `--final-state` passes and stored contents remain unchanged | TEST 9, same tests file |

The three alert demonstrations establish recovery after the job was stopped between batches while files continued to arrive. They do not establish recovery from an interruption inside an active database transaction.

TEST 6 provides the evidence for the in-flight transaction failure and the recreated post-commit checkpoint scenario. These automated tests and demonstrations support the recovery design but do not replace the formal surprise failure drills.