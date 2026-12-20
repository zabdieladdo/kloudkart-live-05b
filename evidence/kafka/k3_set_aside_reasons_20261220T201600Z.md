# K3: reasons for the lines set aside

Read-only analysis of the lines set aside during proof K3 (three kills mid-batch), in the PostgreSQL database `kloudkart_kafka`, on 2026-12-20.
Claude Code ran the SELECT queries below at about 20:22 to 20:24 UTC through `docker compose exec -T db sh -c 'psql -X -U "$POSTGRES_USER" -d kloudkart_kafka -v ON_ERROR_STOP=1 -f -'`; no credential was typed or printed, and nothing in the database or the repo was changed.

## Result

All figures are Observed, from the queries in section Queries; the query number is given with each table.

### Whole database (Q1, Q2, Q7)

The database also holds the effects of K4 (re-upload, batches 31 and 32) and K5a (lost checkpoint, a second query), so not every row belongs to K3.

| Reason | Quarantine rows |
|---|---|
| id_reused | 2,410 |
| suspected_content_duplicate | 27 |
| truncated_row | 17 |
| bad_event_time | 12 |
| invalid_purchase_quantity | 1 |
| Total | 2,467 |

| Run (query, batches) | Quarantine rows |
|---|---|
| K2, query 98fefb07, batch 0 | 24 |
| K2 live, query 98fefb07, batches 1 to 13 | 26 |
| K3, query 98fefb07, batches 14 to 30 | 2,400 |
| K4, query 98fefb07, batches 31 and 32 | 2 |
| K5a, query e7bcca4f, batch 0 | 15 |
| Total | 2,467 |

### K3 window (Q3, Q4)

| Reason | Quarantine rows |
|---|---|
| id_reused | 2,387 |
| truncated_row | 9 |
| bad_event_time | 2 |
| suspected_content_duplicate | 2 |
| Total | 2,400 |

All 2,400 rows selected by source reference belong to query 98fefb07, batches 14 to 30 (Q4).

### Batches 14, 15 and 16 (Q5, Q6)

| Batch | Lines | Inserted | id_reused | truncated_row | Quarantine rows | Already quarantined | Unaccounted |
|---|---|---|---|---|---|---|---|
| 14 | 201 | 1 | 200 | 0 | 200 | 0 | 0 |
| 15 | 436 | 6 | 424 | 1 | 425 | 5 | 0 |
| 16 | 443 | 5 | 435 | 3 | 438 | 0 | 0 |

The quarantine rows counted by offset range (Q5) equal the per-batch counts recorded by the job in `processed_batches` (Q6). "Already quarantined" (`dup_quarantined`) counts set-aside lines whose quarantine row already existed, so no new row was written for them.

### Accounting for K3, batches 14 to 30 (Q6)

3,219 lines = 795 inserted + 16 dup_id + 2,400 quarantined + 8 already quarantined, with 0 headers and 0 unaccounted.
The 2,400 quarantined are 2,387 id_reused + 2 suspected_content_duplicate + 9 truncated_row + 2 bad_event_time.
The job's "set_aside" figure for these batches, 2,408, is the 2,400 quarantined plus the 8 already quarantined.

## Method

- Observed: the topic `shopper-events` has three partitions; each set-aside line keeps its source reference as `shopper-events:<partition>:<offset, 12 digits>` in `quarantine_events.source_file`, which the queries split on `:`.
- Observed: K3 starts where the K2 live run ended. End offsets after K2 live: partition 0 at 1377, partition 1 at 1296, partition 2 at 1240 (`evidence/kafka/k2_live_run_20261220T135638Z.txt`, lines 13 to 15).
- Observed: end offsets after K3: partition 0 at 2497, partition 1 at 2356, partition 2 at 2279 (`evidence/kafka/k3_kill_mid_batch_20261220T135844Z.txt`, lines 47 to 49).
- Observed: the K3 window is therefore offsets 1377 to 2496, 1296 to 2355 and 1240 to 2278, which is 1,120 + 1,060 + 1,039 = 3,219 messages. This equals the generator's 3,219 rows (same K3 file, line 45), the 7,132 messages after K3 minus the 3,913 before (lines 5 and 50), and the 3,219 lines in `processed_batches` for batches 14 to 30 (Q6).
- Observed: the boundaries of batches 14, 15 and 16 come from the "offsets of batch" lines of the K3 file (lines 17 and 18, 28 and 29, 39 and 40). Each batch starts at the end offset of the one before.

| Batch | Partition 0 | Partition 1 | Partition 2 | Messages |
|---|---|---|---|---|
| 14 | 1377 to 1459 | 1296 to 1365 | 1240 to 1287 | 83 + 70 + 48 = 201 |
| 15 | 1460 to 1619 | 1366 to 1522 | 1288 to 1406 | 160 + 157 + 119 = 436 |
| 16 | 1620 to 1772 | 1523 to 1668 | 1407 to 1550 | 153 + 146 + 144 = 443 |

- Observed: each count equals the `lines` the job recorded for that batch (Q6), and every row inside each offset range carries the matching `batch_id` (Q5, min and max batch id).
- Assumption: in Q7, batch 0 is K2 and batches 1 to 13 are the K2 live run. This follows from the order of the proof steps and agrees with the K3 file's "before" line (14 batches, line 8); it was not checked against the job logs for this file.
- Observed: batches 31 and later are K4 (`evidence/kafka/k4_reupload_topic_20261220T140144Z.txt`, "before (last batch 30)", line 4), and query e7bcca4f is the K5a run on a new checkpoint (`evidence/kafka/k5a_lost_checkpoint_earliest_20261220T140438Z.txt`).

## Queries

Each query was run once, as written, at about 20:22 to 20:24 UTC on 2026-12-20. Query ids are shortened to 8 characters inside the queries themselves.

### Q1: whole database, rows by reason

```sql
SELECT coalesce(reason, 'TOTAL') AS reason, count(*) AS quarantine_rows
FROM quarantine_events
GROUP BY ROLLUP (reason)
ORDER BY reason IS NULL, count(*) DESC, reason;
```

Output:

```text
           reason            | quarantine_rows 
-----------------------------+-----------------
 id_reused                   |            2410
 suspected_content_duplicate |              27
 truncated_row               |              17
 bad_event_time              |              12
 invalid_purchase_quantity   |               1
 TOTAL                       |            2467
(6 rows)

```

### Q2: whole database, rows by query

```sql
SELECT left(query_id, 8) AS query, min(batch_id) AS first_batch, max(batch_id) AS last_batch,
       count(*) AS quarantine_rows
FROM quarantine_events
GROUP BY ROLLUP (left(query_id, 8))
ORDER BY left(query_id, 8) IS NULL, 1, 2;
```

Output:

```text
  query   | first_batch | last_batch | quarantine_rows 
----------+-------------+------------+-----------------
 98fefb07 |           0 |         32 |            2452
 e7bcca4f |           0 |          0 |              15
          |           0 |         32 |            2467
(3 rows)

```

### Q7: whole database, rows by run

```sql
SELECT left(query_id, 8) AS query,
       CASE WHEN query_id LIKE 'e7bcca4f%' THEN 'K5a (new checkpoint)'
            WHEN batch_id = 0 THEN 'K2 (batch 0)'
            WHEN batch_id BETWEEN 1 AND 13 THEN 'K2 live (batches 1-13)'
            WHEN batch_id BETWEEN 14 AND 30 THEN 'K3 (batches 14-30)'
            ELSE 'K4 (batches 31 and later)' END AS run,
       count(*) AS quarantine_rows
FROM quarantine_events
GROUP BY 1, 2
ORDER BY 1, 2;
```

Output:

```text
  query   |            run            | quarantine_rows 
----------+---------------------------+-----------------
 98fefb07 | K2 (batch 0)              |              24
 98fefb07 | K2 live (batches 1-13)    |              26
 98fefb07 | K3 (batches 14-30)        |            2400
 98fefb07 | K4 (batches 31 and later) |               2
 e7bcca4f | K5a (new checkpoint)      |              15
(5 rows)

```

### Q3: K3 window by source reference, rows by reason

```sql
WITH q AS (
    SELECT reason, left(query_id, 8) AS query, batch_id,
           split_part(source_file, ':', 2)::int AS p,
           split_part(source_file, ':', 3)::bigint AS o
    FROM quarantine_events
    WHERE source_file LIKE 'shopper-events:%'
)
SELECT coalesce(reason, 'TOTAL') AS reason, count(*) AS quarantine_rows
FROM q
WHERE (p = 0 AND o BETWEEN 1377 AND 2496)
   OR (p = 1 AND o BETWEEN 1296 AND 2355)
   OR (p = 2 AND o BETWEEN 1240 AND 2278)
GROUP BY ROLLUP (reason)
ORDER BY reason IS NULL, count(*) DESC, reason;
```

Output:

```text
           reason            | quarantine_rows 
-----------------------------+-----------------
 id_reused                   |            2387
 truncated_row               |               9
 bad_event_time              |               2
 suspected_content_duplicate |               2
 TOTAL                       |            2400
(5 rows)

```

### Q4: K3 window, query and batch range of its rows

```sql
WITH q AS (
    SELECT left(query_id, 8) AS query, batch_id,
           split_part(source_file, ':', 2)::int AS p,
           split_part(source_file, ':', 3)::bigint AS o
    FROM quarantine_events
    WHERE source_file LIKE 'shopper-events:%'
)
SELECT query, min(batch_id) AS first_batch, max(batch_id) AS last_batch, count(*) AS quarantine_rows
FROM q
WHERE (p = 0 AND o BETWEEN 1377 AND 2496)
   OR (p = 1 AND o BETWEEN 1296 AND 2355)
   OR (p = 2 AND o BETWEEN 1240 AND 2278)
GROUP BY query
ORDER BY query;
```

Output:

```text
  query   | first_batch | last_batch | quarantine_rows 
----------+-------------+------------+-----------------
 98fefb07 |          14 |         30 |            2400
(1 row)

```

### Q5: batches 14, 15 and 16 by offset range, rows by reason

```sql
WITH q AS (
    SELECT reason, batch_id,
           split_part(source_file, ':', 2)::int AS p,
           split_part(source_file, ':', 3)::bigint AS o
    FROM quarantine_events
    WHERE source_file LIKE 'shopper-events:%'
), b AS (
    SELECT reason, batch_id, CASE
        WHEN (p = 0 AND o BETWEEN 1377 AND 1459) OR (p = 1 AND o BETWEEN 1296 AND 1365)
          OR (p = 2 AND o BETWEEN 1240 AND 1287) THEN 14
        WHEN (p = 0 AND o BETWEEN 1460 AND 1619) OR (p = 1 AND o BETWEEN 1366 AND 1522)
          OR (p = 2 AND o BETWEEN 1288 AND 1406) THEN 15
        WHEN (p = 0 AND o BETWEEN 1620 AND 1772) OR (p = 1 AND o BETWEEN 1523 AND 1668)
          OR (p = 2 AND o BETWEEN 1407 AND 1550) THEN 16
    END AS offset_batch
    FROM q
)
SELECT offset_batch, coalesce(reason, 'TOTAL') AS reason, count(*) AS quarantine_rows,
       min(batch_id) AS min_batch_id, max(batch_id) AS max_batch_id
FROM b
WHERE offset_batch IS NOT NULL
GROUP BY offset_batch, ROLLUP (reason)
ORDER BY offset_batch, reason IS NULL, reason;
```

Output:

```text
 offset_batch |    reason     | quarantine_rows | min_batch_id | max_batch_id 
--------------+---------------+-----------------+--------------+--------------
           14 | id_reused     |             200 |           14 |           14
           14 | TOTAL         |             200 |           14 |           14
           15 | id_reused     |             424 |           15 |           15
           15 | truncated_row |               1 |           15 |           15
           15 | TOTAL         |             425 |           15 |           15
           16 | id_reused     |             435 |           16 |           16
           16 | truncated_row |               3 |           16 |           16
           16 | TOTAL         |             438 |           16 |           16
(8 rows)

```

### Q6: job accounting for batches 14, 15, 16 and the K3 total

```sql
SELECT coalesce(batch_id::text, '14-30') AS batch,
       sum(lines) AS lines, sum(headers) AS headers, sum(inserted) AS inserted, sum(dup_id) AS dup_id,
       sum(id_reused) AS id_reused, sum(suspected_content_duplicate) AS content_dup,
       sum(truncated_row) AS truncated, sum(bad_event_time) AS bad_time,
       sum(invalid_purchase_quantity + unmapped_value + unexpected_columns + missing_event_id) AS other,
       sum(dup_quarantined) AS dup_quarantined,
       sum(lines) - sum(headers + inserted + dup_id + id_reused + suspected_content_duplicate + truncated_row
           + bad_event_time + invalid_purchase_quantity + unmapped_value + unexpected_columns
           + missing_event_id + dup_quarantined) AS unaccounted
FROM processed_batches
WHERE query_id LIKE '98fefb07%' AND batch_id BETWEEN 14 AND 30
GROUP BY GROUPING SETS ((batch_id), ())
HAVING batch_id IN (14, 15, 16) OR batch_id IS NULL
ORDER BY batch_id NULLS LAST;
```

Output:

```text
 batch | lines | headers | inserted | dup_id | id_reused | content_dup | truncated | bad_time | other | dup_quarantined | unaccounted 
-------+-------+---------+----------+--------+-----------+-------------+-----------+----------+-------+-----------------+-------------
 14    |   201 |       0 |        1 |      0 |       200 |           0 |         0 |        0 |     0 |               0 |           0
 15    |   436 |       0 |        6 |      0 |       424 |           0 |         1 |        0 |     0 |               5 |           0
 16    |   443 |       0 |        5 |      0 |       435 |           0 |         3 |        0 |     0 |               0 |           0
 14-30 |  3219 |       0 |      795 |     16 |      2387 |           2 |         9 |        2 |     0 |               8 |           0
(4 rows)

```

## Code references

- Observed: `jobs/routing.py:51-61`: the id rule. A line whose `event_id` is already in `raw_events` becomes `dup_id` only if all raw fields match, the raw event time included; otherwise `id_reused` (line 59).
- Observed: `jobs/routing.py:64-71`: the content rule (`suspected_content_duplicate`, line 67) applies only to lines still open after the id rule.
- Observed: `jobs/routing.py:185-189`: the order per pass is id rule, content rule, store, mark stored.
- Observed: `jobs/routing.py:134`: a quarantine row is unique on reason and the hash of the raw line; a repeat is counted as already quarantined.
- Observed: `jobs/stream_events.py:174-187`: the content signature hashes session, product, event kind and the event time in seconds.
- Observed: `event_generator.py:126`: the random generator is seeded from the cohort name only.
- Observed: `event_generator.py:163-166` (session), `169`, `191` and `197` (product), `198` (quantity) and `219` (event id) draw from that seeded generator.
- Observed: `event_generator.py:203-207` with `253`: the event time is the wall clock at batch time minus a seeded offset.
- Observed: `event_generator.py:311-324`: the Kafka sink draws from the random stream the same way as the folder writer.

## Not checked

- Open question: the 9 truncated_row, 2 bad_event_time and 2 suspected_content_duplicate rows in the K3 window were not examined line by line.
- Open question: the Spark job logs for batches 17 to 30 were not re-read for this file, and `jobs/reconcile.py` was not run against K3.
- Assumption: the mapping of batch 0 to K2 and batches 1 to 13 to the K2 live run (Q7) was taken from the order of the proof steps, not from a query.
