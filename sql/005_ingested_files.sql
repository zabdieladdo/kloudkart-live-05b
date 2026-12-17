-- 005_ingested_files.sql: which landed files have been ingested. PostgreSQL 16. Re-runnable.
-- Apply from the repo root, after 001 to 004, with the job stopped:
--   docker compose exec -T db psql -U kloudkart -d kloudkart -f - < sql/005_ingested_files.sql
-- The job needs this table: without it every batch fails before it stores anything.
--
-- One row per file, written in the transaction that stores the file's lines. A file of nothing but repeats
-- leaves no trace in the other tables, so this is the only complete record. tools/freshness_check.py and
-- tools/single_process_ingest.py read it. Files with no lines at all are not listed.

\set ON_ERROR_STOP on
SET client_min_messages = warning;
BEGIN;

CREATE TABLE IF NOT EXISTS ingested_files (
    source_file text        PRIMARY KEY,
    query_id    text        NOT NULL,
    batch_id    bigint      NOT NULL,
    lines       integer,                                          -- NULL for files ingested before this table existed
    landed_at   timestamptz,                                      -- the same
    ingested_at timestamptz NOT NULL DEFAULT clock_timestamp()    -- just before the commit
);

-- Files ingested before this table existed, as far as their names are known.
INSERT INTO ingested_files (source_file, query_id, batch_id, ingested_at)
SELECT DISTINCT ON (source_file) source_file, query_id, batch_id, at
FROM (SELECT source_file, query_id, batch_id, ingested_at AS at FROM raw_events
      UNION ALL SELECT source_file, query_id, batch_id, created_at FROM quarantine_events) f
ORDER BY source_file, at
ON CONFLICT (source_file) DO NOTHING;

COMMIT;
