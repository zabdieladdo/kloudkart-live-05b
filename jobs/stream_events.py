"""Streams landed CSV files into PostgreSQL. Spark 4.1.3 Structured Streaming, PostgreSQL 16.

Run inside the Spark container:
    spark-submit /opt/kloudkart/jobs/stream_events.py            # keeps running
    spark-submit /opt/kloudkart/jobs/stream_events.py --once     # takes what has landed, then stops
Stop it cleanly (finishes the batch in progress first):
    pkill -TERM -f '^python3 .*stream_events.py'

Each micro-batch:
  1. Spark parses the lines and bulk-writes them to stg_events under (query_id, batch_id).
  2. One PostgreSQL transaction claims the batch, gives every line one outcome, stores the new events,
     moves the scoreboard by the rows actually inserted, records the counts and clears staging.
A batch that fails at any point leaves no trace except staging, which the retry deletes first.

The routing rules are the ones in tools/oracle.py. Connection details come from PGHOST, PGPORT,
PGDATABASE, PGUSER and PGPASSWORD, and are never printed.
"""
import argparse
import functools
import operator
import os
import signal
import time
from datetime import datetime, timezone

import psycopg
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from feed_format import EXTRA_FIELDS, FIELDS, header_tests, width_outcomes

CORRUPT = "_corrupt_record"

EVENT_TYPES = {
    "view": ["view", "product_view", "page_view"],
    "add_to_cart": ["add_to_cart", "cart_add", "addtocart"],
    "checkout": ["checkout"],
    "purchase": ["purchase"],
}
CATEGORIES = ["Phones and Accessories", "Appliances", "Fashion", "Groceries"]

LATE_LOG_SECONDS = 300       # later than this is written to late_arrivals
SETTLED_SECONDS = 1800       # later than this is also marked beyond_threshold
WRITER_LOCK = 5_002_001      # advisory lock: one routing transaction at a time


# ---------------------------------------------------------------- Spark: parse

def read_landing(spark, landing_dir, max_files):
    schema = StructType([StructField(c, StringType()) for c in FIELDS + [CORRUPT]])
    return (
        spark.readStream.format("csv").schema(schema)
        .option("header", "false")                      # some files have none; headers are routed out
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", CORRUPT)   # set when a line has other than 12 fields
        .option("escape", '"')
        .option("pathGlobFilter", "*.csv")
        .option("maxFilesPerTrigger", max_files)
        .load(landing_dir)
        .select("*",
                F.col("_metadata.file_path").alias("file_path"),
                F.col("_metadata.file_block_start").alias("block_start"),
                F.col("_metadata.file_modification_time").alias("landed_at"))
    )


def one_of(column, mapping):
    """CASE expression: the key whose list holds the column's value, else NULL."""
    out = F.lit(None).cast("string")
    for name, values in mapping.items():
        out = F.when(column.isin(values), F.lit(name)).otherwise(out)
    return out


def parse(df, query_id, batch_id):
    """One row per physical line, with every value stg_events needs."""
    # Scan order is file order inside a file block; taken before anything can shuffle the rows.
    df = df.withColumn("scan_order", F.monotonically_increasing_id())
    in_file = Window.partitionBy("file_path").orderBy("block_start", "scan_order")

    # PostgreSQL text cannot hold NUL, and one such value would fail the whole batch.
    def clean(c):
        return F.translate(F.coalesce(F.col(c), F.lit("")), "\u0000", "")

    df = df.select("file_path", "landed_at", F.row_number().over(in_file).alias("line_no"),
                   F.col(CORRUPT).isNotNull().alias("is_malformed"), clean(CORRUPT).alias("malformed_line"),
                   *[clean(c).alias(c) for c in FIELDS])

    # For a line with other than 12 fields Spark keeps the first 12 and the original text. Parsing that text
    # again with one more column tells whether it has exactly 13 fields, and gives the last one.
    wide = [f"f{i}" for i in range(len(FIELDS) + EXTRA_FIELDS)]
    df = df.withColumn("wide", F.from_csv("malformed_line", ", ".join(f"{c} STRING" for c in [*wide, CORRUPT]),
                                          {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": CORRUPT, "escape": '"'}))
    # Commas outside quotes, plus one.
    n_fields = F.length(F.regexp_replace(F.regexp_replace("malformed_line", '"([^"]|"")*"', ""), "[^,]", "")) + 1
    fields_in_line = (F.when(~F.col("is_malformed"), F.lit(len(FIELDS)))
                      .when(F.col(f"wide.{CORRUPT}").isNull(), F.lit(len(FIELDS) + 1)).otherwise(n_fields))
    df = df.withColumn("is_header", functools.reduce(operator.and_, header_tests(F.col)))
    # Names on the file's first line when that is a header, else the documented 12.
    header_width = F.coalesce(F.max(F.when(F.col("is_header") & (F.col("line_no") == 1), fields_in_line))
                              .over(Window.partitionBy("file_path")), F.lit(len(FIELDS)))
    is_short, is_too_long = width_outcomes(fields_in_line, header_width)
    df = (df.withColumn("fields_in_line", fields_in_line).withColumn("is_short", is_short)
            .withColumn("is_too_long", is_too_long))

    as_written = F.to_csv(F.struct(*FIELDS), {"escape": '"', "emptyValue": "",
                                              "ignoreLeadingWhiteSpace": "false",
                                              "ignoreTrailingWhiteSpace": "false"})

    day_first = F.col("event_time").rlike(r"^\d{2}/\d{2}/\d{4} \d{2}:\d{2}$")
    event_time = F.coalesce(
        F.expr("try_to_timestamp(event_time, 'yyyy-MM-dd HH:mm:ss')"),
        F.expr("try_to_timestamp(event_time, \"yyyy-MM-dd'T'HH:mm:ssXXX\")"),
        F.expr("CASE WHEN event_time RLIKE '^[0-9]{13}$' THEN timestamp_millis(try_cast(event_time AS BIGINT)) "
               "WHEN event_time RLIKE '^[0-9]{10}$' THEN timestamp_seconds(try_cast(event_time AS BIGINT)) END"),
        F.expr("try_to_timestamp(event_time, 'dd/MM/yyyy HH:mm')"),
    )

    folded = F.regexp_replace(F.regexp_replace(F.lower(F.trim("category")), "&", "and"), r"\s+", " ")
    price = F.expr("try_cast(unit_price AS DECIMAL(18,4))")
    cedis = F.when(F.col("currency") == "GHS", price).when(F.col("currency") == "GHp", price / 100)

    df = (df.withColumn("event_ts", event_time)
            .withColumn("kind", one_of(F.lower(F.trim("event_type")), EVENT_TYPES))
            .withColumn("cedis", cedis.try_cast("decimal(12,2)")))

    signature = F.when(
        (F.trim("session_id") != "") & ~day_first & F.col("event_ts").isNotNull() & F.col("kind").isNotNull(),
        F.md5(F.concat_ws("|", "session_id", "product_id", "kind", F.unix_seconds("event_ts").cast("string"))))

    file_name = F.regexp_extract("file_path", r"([^/]+)$", 1)
    return df.select(
        F.lit(query_id).alias("query_id"),
        F.lit(batch_id).cast("long").alias("batch_id"),
        file_name.alias("source_file"),
        "line_no",
        F.regexp_extract(file_name, r"^events_(\d+)_", 1).try_cast("long").alias("file_seq"),
        "landed_at",
        F.when(F.col("is_malformed"), F.col("malformed_line")).otherwise(as_written).alias("raw_line"),
        "is_header",
        F.col("is_short").alias("is_malformed"),
        "is_too_long",
        F.when(~F.col("is_short") & ~F.col("is_too_long") & (F.col("fields_in_line") > len(FIELDS)),
               F.col(f"wide.{wide[-1]}")).alias("extra_value"),
        "event_id",
        F.col("event_time").alias("event_time_raw"),
        "session_id", "customer_id", "product_id",
        F.col("category").alias("category_raw"),
        F.col("event_type").alias("event_type_raw"),
        F.col("quantity").alias("quantity_raw"),
        F.col("unit_price").alias("unit_price_raw"),
        "currency", "device", "city",
        F.col("event_ts").alias("event_time"),
        F.col("kind").alias("event_type"),
        one_of(folded, {c: [c.lower()] for c in CATEGORIES}).alias("category_feed"),
        F.expr("try_cast(quantity AS INT)").alias("quantity"),
        F.when(F.col("cedis") > 0, F.col("cedis")).alias("unit_price_ghs"),
        signature.alias("content_sig"),
    )


# ---------------------------------------------------------------- PostgreSQL: route and store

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
           quantity, unit_price_ghs, currency, nullif(device, ''), nullif(city, ''),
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
    SELECT * FROM routed WHERE outcome IN ('truncated_row', 'unexpected_columns', 'bad_event_time', 'unmapped_value',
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
    truncated_row = s.truncated_row, unexpected_columns = s.unexpected_columns, bad_event_time = s.bad_event_time, unmapped_value = s.unmapped_value,
    invalid_purchase_quantity = s.invalid_purchase_quantity, id_reused = s.id_reused,
    suspected_content_duplicate = s.suspected_content_duplicate,
    dup_quarantined = (SELECT count(*) FROM held) - s.total
FROM seen, stored_reasons s
WHERE b.query_id = %(q)s AND b.batch_id = %(b)s
RETURNING b.lines, b.inserted, b.lines - b.headers - b.inserted - b.dup_id AS set_aside
"""

CLEAR_STAGING = "DELETE FROM stg_events WHERE query_id = %(q)s AND batch_id = %(b)s"


def route_and_store(query_id, batch_id):
    key = {"q": query_id, "b": batch_id}
    with psycopg.connect() as conn, conn.cursor() as cur:      # rolls back on any error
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
        cur.execute(CLEAR_STAGING, key)
        routed = time.monotonic()
        conn.commit()
        return (*counts, time.monotonic() - routed)


# ---------------------------------------------------------------- streaming query

def checkpoint_path():
    """One checkpoint per database, so a job pointed at another database never skips files as already read.
    The kloudkart checkpoint keeps the name it was created with."""
    database = os.environ["PGDATABASE"]
    name = "stream_events" if database == "kloudkart" else f"stream_events_{database}"
    return os.path.join(os.environ["CHECKPOINT_DIR"], name)


def make_batch_writer(spark):
    url = f"jdbc:postgresql://{os.environ['PGHOST']}:{os.environ['PGPORT']}/{os.environ['PGDATABASE']}"
    props = {"user": os.environ["PGUSER"], "password": os.environ["PGPASSWORD"],
             "driver": "org.postgresql.Driver", "batchsize": "5000", "reWriteBatchedInserts": "true"}

    def write_batch(df, batch_id):
        started, started_at = time.monotonic(), datetime.now(timezone.utc)
        query_id = df.sparkSession.sparkContext.getLocalProperty("sql.streaming.queryId")
        if not query_id:
            raise RuntimeError("no streaming query id; the batch cannot be keyed")
        with psycopg.connect() as conn:                        # a failed attempt may have left rows
            conn.execute(CLEAR_STAGING, {"q": query_id, "b": batch_id})
        parse(df, query_id, batch_id).write.jdbc(url, "stg_events", mode="append", properties=props)
        staged = time.monotonic()
        counts = route_and_store(query_id, batch_id)
        ended = time.monotonic()
        if counts is None:
            print(f"batch {batch_id}: already processed, skipped", flush=True)
        else:
            print(f"batch {batch_id}: lines={counts[0]} inserted={counts[1]} set_aside={counts[2]} "
                  f"seconds={ended - started:.2f} began={started_at:%H:%M:%S.%f} parse_and_stage={staged - started:.3f} "
                  f"route_and_store={ended - staged - counts[3]:.3f} commit={counts[3]:.3f}", flush=True)

    return write_batch


def log_triggers(query, last):
    """Prints Spark's own timing for each batch finished since `last`. Returns the newest batch id printed."""
    for p in query.recentProgress:
        if p.batchId > last and "addBatch" in p.durationMs:
            last = p.batchId
            print(f"trigger {last}: at={p.timestamp} " + " ".join(f"{k}={v}" for k, v in sorted(p.durationMs.items()))
                  + " (ms)", flush=True)
    return last


def run_until_stopped(query):
    """Waits for the query to end. On SIGTERM or SIGINT, lets the current batch finish, then stops."""
    asked, last = [], -1
    for s in (signal.SIGTERM, signal.SIGINT):
        signal.signal(s, lambda *_: asked.append(True))
    while not query.awaitTermination(1):                       # raises if a batch failed
        last = log_triggers(query, last)
        if asked:
            print("stop requested", flush=True)
            while query.status["isTriggerActive"]:
                time.sleep(0.2)
            query.stop()
            return


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--once", action="store_true", help="process what has landed, then stop")
    ap.add_argument("--trigger-seconds", type=float, default=float(os.environ.get("TRIGGER_SECONDS", "5")))
    ap.add_argument("--max-files", type=int, default=int(os.environ.get("MAX_FILES_PER_TRIGGER", "1000")))
    args = ap.parse_args()

    spark = (
        SparkSession.builder.appName("kloudkart-stream-events").master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.ansi.enabled", "true")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    writer = (
        read_landing(spark, os.environ["LANDING_DIR"], args.max_files).writeStream
        .queryName("stream_events")
        .option("checkpointLocation", checkpoint_path())
        .foreachBatch(make_batch_writer(spark))
    )
    writer = (writer.trigger(availableNow=True) if args.once
              else writer.trigger(processingTime=f"{args.trigger_seconds} seconds"))
    query = writer.start()
    conf = spark.conf
    print(f"started: database={os.environ['PGDATABASE']} checkpoint={checkpoint_path()} query_id={query.id} mode={'once' if args.once else f'every {args.trigger_seconds} s'} "
          f"max_files={args.max_files} spark={spark.version} master={spark.sparkContext.master} "
          f"shuffle_partitions={conf.get('spark.sql.shuffle.partitions')} timezone={conf.get('spark.sql.session.timeZone')} "
          f"ansi={conf.get('spark.sql.ansi.enabled')} "
          f"driver_memory={spark.sparkContext.getConf().get('spark.driver.memory', 'default')}", flush=True)
    run_until_stopped(query)
    print("stopped", flush=True)


if __name__ == "__main__":
    main()
