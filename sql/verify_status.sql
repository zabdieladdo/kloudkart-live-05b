-- verify_status.sql: one look at the streaming job from the database side. PostgreSQL 16. Read-only.
--   docker compose exec -T db psql -U kloudkart -d kloudkart -f - < sql/verify_status.sql
-- What healthy and stuck look like is in runbook.md.

\echo '1. Last 8 batches'
SELECT batch_id,
       to_char(processed_at AT TIME ZONE 'UTC', 'HH24:MI:SS') AS at_utc,
       lines, inserted, dup_id, id_reused,
       lines - headers - inserted - dup_id - id_reused AS other_set_aside
FROM processed_batches ORDER BY processed_at DESC LIMIT 8;

\echo '2. Quarantine, new lines in the last 10 minutes and in total'
SELECT reason,
       count(*) FILTER (WHERE created_at > now() - interval '10 minutes') AS last_10_min,
       count(*) AS total
FROM quarantine_events GROUP BY reason ORDER BY total DESC;

\echo '3. Must all be ok, except seconds_since_last_batch'
SELECT round(extract(epoch FROM now() - (SELECT max(processed_at) FROM processed_batches)))
           AS seconds_since_last_batch,
       CASE WHEN (SELECT count(*) FROM batch_reconciliation WHERE unaccounted <> 0) = 0
            THEN 'ok' ELSE 'WRONG' END AS every_line_accounted_for,
       CASE WHEN (SELECT coalesce(sum(n), 0) FROM scoreboard) = (SELECT count(*) FROM raw_events)
            THEN 'ok' ELSE 'WRONG' END AS scoreboard_equals_raw_events,
       (SELECT count(*) FROM raw_events) AS events_stored;

\echo '4. Database sessions on this database that are waiting or working'
SELECT pid, state, wait_event_type,
       round(extract(epoch FROM now() - query_start)) AS seconds,
       left(regexp_replace(query, '\s+', ' ', 'g'), 60) AS query
FROM pg_stat_activity
WHERE datname = current_database() AND pid <> pg_backend_pid() AND state <> 'idle';
