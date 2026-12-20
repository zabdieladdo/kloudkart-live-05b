-- Apply after 005 with the writer stopped. Historical rows are never changed.
-- Preflight in psql. A nonzero result requires review and an isolated rebuild.
-- SELECT count(*) FROM raw_events
-- WHERE btrim(event_id, ' ' || chr(9) || chr(10) || chr(11) || chr(12) || chr(13)) = '';
\set ON_ERROR_STOP on
BEGIN;

ALTER TABLE processed_batches
    ADD COLUMN IF NOT EXISTS missing_event_id integer NOT NULL DEFAULT 0;

CREATE OR REPLACE VIEW batch_reconciliation AS
SELECT query_id, batch_id, processed_at, lines,
       lines - headers - inserted
             - truncated_row - bad_event_time - invalid_purchase_quantity
             - dup_id - id_reused - suspected_content_duplicate
             - unmapped_value - dup_quarantined - unexpected_columns
             - missing_event_id AS unaccounted
FROM processed_batches;

COMMIT;
