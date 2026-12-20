"""Gives every staged line of a batch one outcome and stores the batch, in one PostgreSQL transaction.
Used by jobs/stream_events.py and tools/single_process_ingest.py. Needs psycopg only. The rules are the ones
in tools/oracle.py. Connection details come from the PG* environment variables."""

import time

import psycopg

LATE_LOG_SECONDS = 300  # later than this is written to late_arrivals
SETTLED_SECONDS = 1800  # later than this is also marked beyond_threshold
WRITER_LOCK = 5_002_001  # advisory lock: one routing transaction at a time

CLAIM = """
INSERT INTO processed_batches (query_id, batch_id) VALUES (%(q)s, %(b)s)
ON CONFLICT (query_id, batch_id) DO NOTHING RETURNING batch_id
"""

# Rules that need only the line itself. outcome stays NULL for lines that go on to the id and content rules.
ROUTE_BY_LINE = """
CREATE TEMP TABLE routed ON COMMIT DROP AS
SELECT s.*,
       coalesce(p.category, s.category_feed) AS category,
       CASE WHEN p.category IS NULL THEN 'feed' ELSE 'product' END AS category_source,
       row_number() OVER (ORDER BY s.landed_at, s.file_seq NULLS LAST, s.source_file, s.line_no) AS ord,
       CASE WHEN s.is_header THEN 'header_line'
            WHEN s.is_malformed THEN 'truncated_row'
            WHEN s.is_too_long THEN 'unexpected_columns'
            WHEN btrim(s.event_id, ' ' || chr(9) || chr(10) || chr(11) || chr(12) || chr(13)) = ''
                THEN 'missing_event_id'
            WHEN s.event_time IS NULL THEN 'bad_event_time'
            WHEN s.event_type IS NULL OR coalesce(p.category, s.category_feed) IS NULL THEN 'unmapped_value'
            WHEN s.event_type = 'purchase' AND coalesce(s.quantity, 0) <= 0 THEN 'invalid_purchase_quantity'
       END AS outcome
FROM stg_events s
LEFT JOIN product_category p ON p.product_id = s.product_id
WHERE s.query_id = %(q)s AND s.batch_id = %(b)s
"""

PREPARE = [
    "CREATE UNIQUE INDEX ON routed (ord)",
    "CREATE INDEX ON routed (event_id) WHERE outcome IS NULL",
    "ANALYZE routed",
    """CREATE TEMP TABLE stored (event_id text, event_time timestamptz, category text, event_type text,
                                 landed_at timestamptz, source_file text, source_line integer) ON COMMIT DROP""",
]

# The four steps below repeat until every line has an outcome. A line is only judged once every earlier
# line that could affect it has been, so the result is the same as reading the lines one by one.

# The id is taken, by an earlier batch or an earlier line.
ROUTE_KNOWN_IDS = """
UPDATE routed r
SET outcome = CASE WHEN
        (e.event_time_raw, coalesce(e.session_id, ''), coalesce(e.customer_id, ''), coalesce(e.product_id, ''),
         e.category_raw, e.event_type_raw, e.quantity_raw, e.unit_price_raw, e.currency,
         coalesce(e.device, ''), coalesce(e.city, ''))
      = (r.event_time_raw, r.session_id, r.customer_id, r.product_id,
         r.category_raw, r.event_type_raw, r.quantity_raw, r.unit_price_raw, r.currency, r.device, r.city)
    THEN 'dup_id' ELSE 'id_reused' END
FROM raw_events e
WHERE r.outcome IS NULL AND e.event_id = r.event_id
"""

# The first open line for a new id, when a stored event already has its signature.
ROUTE_KNOWN_CONTENT = """
UPDATE routed r
SET outcome = 'suspected_content_duplicate'
FROM (SELECT DISTINCT ON (event_id) ord, content_sig FROM routed
      WHERE outcome IS NULL ORDER BY event_id, ord) f
WHERE r.ord = f.ord AND EXISTS (SELECT 1 FROM raw_events e WHERE e.content_sig = f.content_sig)
"""

# Open lines that are first for both their id and their signature.
STORE_NEW = """
WITH open AS (
    SELECT *, min(ord) OVER (PARTITION BY event_id) AS first_for_id,
              min(ord) OVER (PARTITION BY content_sig) AS first_for_sig
    FROM routed WHERE outcome IS NULL
), ready AS (
    SELECT * FROM open o
    WHERE ord = first_for_id AND (content_sig IS NULL OR ord = first_for_sig)
      AND NOT EXISTS (SELECT 1 FROM raw_events e WHERE e.content_sig = o.content_sig)
), ins AS (
    INSERT INTO raw_events (
        event_id, event_time, session_id, customer_id, product_id, category, category_source, event_type,
        quantity, unit_price_ghs, currency, device, city,
        event_time_raw, quantity_raw, unit_price_raw, category_raw, event_type_raw,
        is_price_converted, is_price_unusable, is_quantity_invalid,
        content_sig, extra_value, source_file, source_line, query_id, batch_id, landed_at)
    SELECT event_id, event_time, nullif(session_id, ''), nullif(customer_id, ''), nullif(product_id, ''),
           category, category_source, event_type,
           CASE WHEN quantity > 0 THEN quantity END,   -- 0, negative or unreadable: NULL; quantity_raw keeps what was sent
           unit_price_ghs, currency, nullif(device, ''), nullif(city, ''),
           event_time_raw, quantity_raw, unit_price_raw, category_raw, event_type_raw,
           currency = 'GHp' AND unit_price_ghs IS NOT NULL, unit_price_ghs IS NULL, coalesce(quantity, 0) <= 0,
           content_sig, extra_value, source_file, line_no, query_id, batch_id, landed_at
    FROM ready
    ON CONFLICT (event_id) DO NOTHING
    RETURNING event_id, event_time, category, event_type, landed_at, source_file, source_line
)
INSERT INTO stored SELECT * FROM ins
"""

# Separate from STORE_NEW on purpose. Inside it PostgreSQL expects 3 new rows whatever the batch size and
# joins them row by row, which took 30 s for 15,000 rows. Here it sees the real size of both tables.
MARK_STORED = """
UPDATE routed r SET outcome = 'inserted'
FROM stored s
WHERE r.outcome IS NULL AND r.source_file = s.source_file AND r.line_no = s.source_line
"""

OPEN_LINES = "SELECT count(*) FROM routed WHERE outcome IS NULL"

MOVE_SCOREBOARD = """
INSERT INTO scoreboard AS b (minute, category, event_type, n)
SELECT date_trunc('minute', event_time), category, event_type, count(*) FROM stored GROUP BY 1, 2, 3
ON CONFLICT (minute, category, event_type) DO UPDATE SET n = b.n + excluded.n
"""

LOG_LATE = """
INSERT INTO late_arrivals (event_id, delay_seconds, beyond_threshold)
SELECT event_id, least(floor(delay), 2147483647)::integer, delay > %(settled)s
FROM (SELECT event_id, extract(epoch FROM landed_at - event_time) AS delay FROM stored) d
WHERE delay > %(log)s
"""

QUARANTINE_AND_COUNT = """
WITH held AS (
    SELECT * FROM routed WHERE outcome IN ('truncated_row', 'unexpected_columns', 'missing_event_id', 'bad_event_time', 'unmapped_value',
        'invalid_purchase_quantity', 'id_reused', 'suspected_content_duplicate')
), q AS (
    INSERT INTO quarantine_events (query_id, batch_id, source_file, line_no, raw_line, reason)
    SELECT query_id, batch_id, source_file, line_no, raw_line, outcome FROM held ORDER BY ord
    ON CONFLICT (reason, md5(raw_line)) DO NOTHING
    RETURNING reason
), stored_reasons AS (
    SELECT count(*) AS total,
           count(*) FILTER (WHERE reason = 'truncated_row') AS truncated_row,
           count(*) FILTER (WHERE reason = 'unexpected_columns') AS unexpected_columns,
           count(*) FILTER (WHERE reason = 'missing_event_id') AS missing_event_id,
           count(*) FILTER (WHERE reason = 'bad_event_time') AS bad_event_time,
           count(*) FILTER (WHERE reason = 'unmapped_value') AS unmapped_value,
           count(*) FILTER (WHERE reason = 'invalid_purchase_quantity') AS invalid_purchase_quantity,
           count(*) FILTER (WHERE reason = 'id_reused') AS id_reused,
           count(*) FILTER (WHERE reason = 'suspected_content_duplicate') AS suspected_content_duplicate
    FROM q
), seen AS (
    SELECT count(*) AS lines,
           count(*) FILTER (WHERE outcome = 'header_line') AS headers,
           count(*) FILTER (WHERE outcome = 'dup_id') AS dup_id
    FROM routed
)
UPDATE processed_batches b
SET lines = seen.lines, headers = seen.headers, dup_id = seen.dup_id,
    inserted = (SELECT count(*) FROM stored),
    missing_event_id = s.missing_event_id,
    truncated_row = s.truncated_row, unexpected_columns = s.unexpected_columns, bad_event_time = s.bad_event_time, unmapped_value = s.unmapped_value,
    invalid_purchase_quantity = s.invalid_purchase_quantity, id_reused = s.id_reused,
    suspected_content_duplicate = s.suspected_content_duplicate,
    dup_quarantined = (SELECT count(*) FROM held) - s.total
FROM seen, stored_reasons s
WHERE b.query_id = %(q)s AND b.batch_id = %(b)s
RETURNING b.lines, b.inserted, b.lines - b.headers - b.inserted - b.dup_id AS set_aside
"""

RECORD_FILES = """
INSERT INTO ingested_files (source_file, query_id, batch_id, lines, landed_at)
SELECT source_file, query_id, batch_id, count(*), min(landed_at) FROM routed GROUP BY 1, 2, 3
ON CONFLICT (source_file) DO NOTHING
"""

CLEAR_STAGING = "DELETE FROM stg_events WHERE query_id = %(q)s AND batch_id = %(b)s"


def route_and_store(query_id, batch_id):
    key = {"q": query_id, "b": batch_id}
    with psycopg.connect() as conn, conn.cursor() as cur:  # rolls back on any error
        cur.execute("SELECT pg_advisory_xact_lock(%s)", (WRITER_LOCK,))
        if cur.execute(CLAIM, key).fetchone() is None:
            cur.execute(CLEAR_STAGING, key)
            return None
        cur.execute(ROUTE_BY_LINE, key)
        for statement in PREPARE:
            cur.execute(statement)
        while cur.execute(OPEN_LINES).fetchone()[0]:
            cur.execute(ROUTE_KNOWN_IDS)
            cur.execute(ROUTE_KNOWN_CONTENT)
            cur.execute(STORE_NEW)
            cur.execute(MARK_STORED)
        cur.execute(MOVE_SCOREBOARD)
        cur.execute(LOG_LATE, {"log": LATE_LOG_SECONDS, "settled": SETTLED_SECONDS})
        counts = cur.execute(QUARANTINE_AND_COUNT, key).fetchone()
        cur.execute(RECORD_FILES)
        cur.execute(CLEAR_STAGING, key)
        routed = time.monotonic()
        conn.commit()
        return (*counts, time.monotonic() - routed)
