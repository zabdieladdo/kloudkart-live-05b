-- 003_staging.sql: working table for one batch at a time. PostgreSQL 16. Re-runnable.
-- Apply from the repo root, after 001 and 002:
--   docker compose exec -T db psql -U kloudkart -d kloudkart -f - < sql/003_staging.sql
-- Spark bulk-writes a batch here; the routing transaction reads it and deletes it. Empty between batches.
-- UNLOGGED: the content is rebuilt from landing/ on a retry, so it does not need to survive a crash.

\set ON_ERROR_STOP on
BEGIN;

CREATE UNLOGGED TABLE IF NOT EXISTS stg_events (
    query_id           text        NOT NULL,
    batch_id           bigint      NOT NULL,
    source_file        text        NOT NULL,
    line_no            integer     NOT NULL,   -- physical line, first = 1
    file_seq           bigint,                 -- number in the file name, for ordering only
    landed_at          timestamptz NOT NULL,
    raw_line           text        NOT NULL,
    is_header          boolean     NOT NULL,
    is_malformed       boolean     NOT NULL,   -- not exactly 12 fields
    -- the 12 fields as received, '' when blank or missing
    event_id           text        NOT NULL,
    event_time_raw     text        NOT NULL,
    session_id         text        NOT NULL,
    customer_id        text        NOT NULL,
    product_id         text        NOT NULL,
    category_raw       text        NOT NULL,
    event_type_raw     text        NOT NULL,
    quantity_raw       text        NOT NULL,
    unit_price_raw     text        NOT NULL,
    currency           text        NOT NULL,
    device             text        NOT NULL,
    city               text        NOT NULL,
    -- parsed values, NULL when they cannot be read
    event_time         timestamptz,
    event_type         text,
    category_feed      text,                   -- written category with its spelling corrected
    quantity           integer,
    unit_price_ghs     numeric(12,2),
    content_sig        text,
    PRIMARY KEY (query_id, batch_id, source_file, line_no)
);

COMMIT;
