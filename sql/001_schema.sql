-- 001_schema.sql: tables and views for the streaming job. PostgreSQL 16. Re-runnable.
-- Apply from the repo root:
--   docker compose exec -T db psql -U kloudkart -d kloudkart -f - < sql/001_schema.sql
-- IF NOT EXISTS creates what is missing; it never alters an existing table.
-- Once the tables hold data, a change to a table goes in a new numbered file.

\set ON_ERROR_STOP on
BEGIN;

-- One row per counted event. The first accepted row for an event_id wins.
-- Every row here is counted on the scoreboard once, in the minute it happened.
CREATE TABLE IF NOT EXISTS raw_events (
    event_id            text        PRIMARY KEY,
    event_time          timestamptz NOT NULL,
    session_id          text,                          -- NULL when blank in the feed
    customer_id         text,                          -- NULL when blank in the feed
    product_id          text,                          -- NULL when blank in the feed
    category            text        NOT NULL,          -- standard name
    category_source     text        NOT NULL DEFAULT 'feed'
        CHECK (category_source IN ('feed', 'product')),
        -- product: looked up in product_category; feed: as written, spelling corrected
    event_type          text        NOT NULL
        CHECK (event_type IN ('view', 'add_to_cart', 'checkout', 'purchase')),
    quantity            integer,
    unit_price_ghs      numeric(12,2),                 -- cedis, after any GHp conversion
    currency            text        NOT NULL,          -- as received
    device              text,
    city                text,
    -- original text, exactly as received
    event_time_raw      text        NOT NULL,
    quantity_raw        text        NOT NULL,
    unit_price_raw      text        NOT NULL,
    category_raw        text        NOT NULL,
    event_type_raw      text        NOT NULL,
    -- flags
    is_price_converted  boolean     NOT NULL DEFAULT false,  -- GHp divided by 100
    is_price_unusable   boolean     NOT NULL DEFAULT false,
    is_quantity_invalid boolean     NOT NULL DEFAULT false,  -- zero, negative or not a whole number
    -- session, product, event_type and second; NULL when the session is blank or the time has no seconds
    content_sig         text,
    -- where the row came from
    source_file         text        NOT NULL,
    source_line         integer     NOT NULL,          -- physical line, first = 1
    query_id            text        NOT NULL,
    batch_id            bigint      NOT NULL,
    landed_at           timestamptz NOT NULL,          -- when the file appeared in landing/
    ingested_at         timestamptz NOT NULL DEFAULT now(),  -- start of the writing transaction
    CONSTRAINT null_price_is_flagged    CHECK (unit_price_ghs IS NOT NULL OR is_price_unusable),
    CONSTRAINT null_quantity_is_flagged CHECK (quantity IS NOT NULL OR is_quantity_invalid)
);

-- Finds an earlier row with the same signature.
CREATE INDEX IF NOT EXISTS raw_events_content_sig_idx
    ON raw_events (content_sig) WHERE content_sig IS NOT NULL;

-- Lines that are not counted, with one reason each: truncated_row, bad_event_time, unmapped_value,
-- invalid_purchase_quantity, id_reused or suspected_content_duplicate. Identical repeats of a counted
-- event (dup_id) are only counted in processed_batches. The same line with the same reason is stored
-- once, so a replayed file adds no rows here, whatever its name; repeats go to dup_quarantined.
-- source_file and line_no say where the line was first seen.
CREATE TABLE IF NOT EXISTS quarantine_events (
    query_id    text        NOT NULL,
    batch_id    bigint      NOT NULL,
    source_file text        NOT NULL,
    line_no     integer     NOT NULL,
    raw_line    text        NOT NULL,
    reason      text        NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now()
);

-- Target for INSERT ... ON CONFLICT (reason, md5(raw_line)) DO NOTHING.
-- raw_line is stored without its line ending.
CREATE UNIQUE INDEX IF NOT EXISTS quarantine_events_reason_line_key
    ON quarantine_events (reason, md5(raw_line));

-- Batch sentinel, written in the same transaction as the batch's rows. query_id is Spark's
-- streaming query id: kept across restarts, new when the checkpoint is new.
-- Each line belongs to exactly one count. batch_reconciliation shows any that do not.
-- The reason counts are lines newly stored in quarantine_events.
CREATE TABLE IF NOT EXISTS processed_batches (
    query_id                    text        NOT NULL,
    batch_id                    bigint      NOT NULL,
    lines                       integer     NOT NULL DEFAULT 0,
    headers                     integer     NOT NULL DEFAULT 0,
    inserted                    integer     NOT NULL DEFAULT 0,
    truncated_row               integer     NOT NULL DEFAULT 0,
    bad_event_time              integer     NOT NULL DEFAULT 0,
    invalid_purchase_quantity   integer     NOT NULL DEFAULT 0,
    dup_id                      integer     NOT NULL DEFAULT 0,  -- id seen, same content
    id_reused                   integer     NOT NULL DEFAULT 0,  -- id seen, different content
    suspected_content_duplicate integer     NOT NULL DEFAULT 0,  -- same signature, different id
    processed_at                timestamptz NOT NULL DEFAULT now(),
    unmapped_value              integer     NOT NULL DEFAULT 0,  -- event type or category not on the list
    dup_quarantined             integer     NOT NULL DEFAULT 0,  -- already in quarantine, same reason
    PRIMARY KEY (query_id, batch_id)
);

-- Events per minute of event_time. Moves only by rows inserted into raw_events.
CREATE TABLE IF NOT EXISTS scoreboard (
    minute     timestamptz NOT NULL,
    category   text        NOT NULL,
    event_type text        NOT NULL,
    n          bigint      NOT NULL,
    PRIMARY KEY (minute, category, event_type)
);

-- Log of late events. They are counted like any other; this records that it happened.
CREATE TABLE IF NOT EXISTS late_arrivals (
    event_id         text    PRIMARY KEY REFERENCES raw_events (event_id),
    delay_seconds    integer NOT NULL,     -- landed_at minus event_time
    beyond_threshold boolean NOT NULL      -- delay over 1,800 s
);

-- unaccounted must be 0. Anything else means lines were lost or counted twice.
CREATE OR REPLACE VIEW batch_reconciliation AS
SELECT query_id, batch_id, processed_at, lines,
       lines - headers - inserted
             - truncated_row - bad_event_time - invalid_purchase_quantity
             - dup_id - id_reused - suspected_content_duplicate
             - unmapped_value - dup_quarantined AS unaccounted
FROM processed_batches;

-- Minutes that ended at least 30 minutes ago. Measured from the end of the minute, so an event
-- up to 1,800 s late always lands before its minute settles.
CREATE OR REPLACE VIEW settled_minutes AS
SELECT DISTINCT minute, minute + interval '31 minutes' AS settled_at
FROM scoreboard
WHERE minute <= now() - interval '31 minutes';

COMMIT;
