-- 004_extra_column.sql: files with one column more than documented. PostgreSQL 16. Re-runnable.
-- Apply from the repo root, after 001 to 003, with the job stopped:
--   docker compose exec -T db psql -U kloudkart -d kloudkart -f - < sql/004_extra_column.sql
-- The job needs these columns: without them every batch fails before it stores anything.
--
-- A line with 13 fields is used when the first line of its file is a header; the 13th value is kept in
-- extra_value. Any other line with more than 12 fields goes to quarantine_events with the reason
-- unexpected_columns. truncated_row now means fewer than 12 fields. The reason column has no CHECK, so a
-- new reason cannot fail a batch; the list of reasons is in jobs/stream_events.py.

\set ON_ERROR_STOP on
SET client_min_messages = warning;      -- hides "already exists, skipping" on a re-run
BEGIN;

ALTER TABLE raw_events        ADD COLUMN IF NOT EXISTS extra_value text;      -- as received; NULL when blank or absent
ALTER TABLE processed_batches ADD COLUMN IF NOT EXISTS unexpected_columns integer NOT NULL DEFAULT 0;
ALTER TABLE stg_events        ADD COLUMN IF NOT EXISTS extra_value text;
ALTER TABLE stg_events        ADD COLUMN IF NOT EXISTS is_too_long boolean NOT NULL DEFAULT false;

-- As in 001, plus unexpected_columns. 001 puts its own version back when it is re-run, so run 004 after it.
CREATE OR REPLACE VIEW batch_reconciliation AS
SELECT query_id, batch_id, processed_at, lines,
       lines - headers - inserted
             - truncated_row - bad_event_time - invalid_purchase_quantity
             - dup_id - id_reused - suspected_content_duplicate
             - unmapped_value - dup_quarantined - unexpected_columns AS unaccounted
FROM processed_batches;

COMMIT;
