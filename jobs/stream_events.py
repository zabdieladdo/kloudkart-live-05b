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
from feed_format import (
    CATEGORIES,
    EVENT_TYPES,
    EXTRA_FIELDS,
    FIELDS,
    header_tests,
    width_outcomes,
)
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType
from routing import CLEAR_STAGING, route_and_store

CORRUPT = "_corrupt_record"


# ---------------------------------------------------------------- Spark: parse


def read_landing(spark, landing_dir, max_files):
    schema = StructType([StructField(c, StringType()) for c in FIELDS + [CORRUPT]])
    return (
        spark.readStream.format("csv")
        .schema(schema)
        .option("header", "false")  # some files have none; headers are routed out
        .option("mode", "PERMISSIVE")
        .option(
            "columnNameOfCorruptRecord", CORRUPT
        )  # set when a line has other than 12 fields
        .option("escape", '"')
        .option("pathGlobFilter", "*.csv")
        .option("maxFilesPerTrigger", max_files)
        .load(landing_dir)
        .select(
            "*",
            F.col("_metadata.file_path").alias("file_path"),
            F.col("_metadata.file_block_start").alias("block_start"),
            F.col("_metadata.file_modification_time").alias("landed_at"),
        )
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

    df = df.select(
        "file_path",
        "landed_at",
        F.row_number().over(in_file).alias("line_no"),
        F.col(CORRUPT).isNotNull().alias("is_malformed"),
        clean(CORRUPT).alias("malformed_line"),
        *[clean(c).alias(c) for c in FIELDS],
    )

    # For a line with other than 12 fields Spark keeps the first 12 and the original text. Parsing that text
    # again with one more column tells whether it has exactly 13 fields, and gives the last one.
    wide = [f"f{i}" for i in range(len(FIELDS) + EXTRA_FIELDS)]
    df = df.withColumn(
        "wide",
        F.from_csv(
            "malformed_line",
            ", ".join(f"{c} STRING" for c in [*wide, CORRUPT]),
            {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": CORRUPT, "escape": '"'},
        ),
    )
    # Commas outside quotes, plus one.
    n_fields = (
        F.length(
            F.regexp_replace(
                F.regexp_replace("malformed_line", '"([^"]|"")*"', ""), "[^,]", ""
            )
        )
        + 1
    )
    fields_in_line = (
        F.when(~F.col("is_malformed"), F.lit(len(FIELDS)))
        .when(F.col(f"wide.{CORRUPT}").isNull(), F.lit(len(FIELDS) + 1))
        .otherwise(n_fields)
    )
    df = df.withColumn(
        "is_header", functools.reduce(operator.and_, header_tests(F.col))
    )
    # Names on the file's first line when that is a header, else the documented 12.
    header_width = F.coalesce(
        F.max(
            F.when(F.col("is_header") & (F.col("line_no") == 1), fields_in_line)
        ).over(Window.partitionBy("file_path")),
        F.lit(len(FIELDS)),
    )
    is_short, is_too_long = width_outcomes(fields_in_line, header_width)
    df = (
        df.withColumn("fields_in_line", fields_in_line)
        .withColumn("is_short", is_short)
        .withColumn("is_too_long", is_too_long)
    )

    as_written = F.to_csv(
        F.struct(*FIELDS),
        {
            "escape": '"',
            "emptyValue": "",
            "ignoreLeadingWhiteSpace": "false",
            "ignoreTrailingWhiteSpace": "false",
        },
    )

    day_first = F.col("event_time").rlike(r"^\d{2}/\d{2}/\d{4} \d{2}:\d{2}$")
    event_time = F.coalesce(
        F.expr("try_to_timestamp(event_time, 'yyyy-MM-dd HH:mm:ss')"),
        F.expr("try_to_timestamp(event_time, \"yyyy-MM-dd'T'HH:mm:ssXXX\")"),
        F.expr(
            "CASE WHEN event_time RLIKE '^[0-9]{13}$' THEN timestamp_millis(try_cast(event_time AS BIGINT)) "
            "WHEN event_time RLIKE '^[0-9]{10}$' THEN timestamp_seconds(try_cast(event_time AS BIGINT)) END"
        ),
        F.expr("try_to_timestamp(event_time, 'dd/MM/yyyy HH:mm')"),
    )

    folded = F.regexp_replace(
        F.regexp_replace(F.lower(F.trim("category")), "&", "and"), r"\s+", " "
    )
    price = F.expr("try_cast(unit_price AS DECIMAL(18,4))")
    cedis = F.when(F.col("currency") == "GHS", price).when(
        F.col("currency") == "GHp", price / 100
    )

    df = (
        df.withColumn("event_ts", event_time)
        .withColumn("kind", one_of(F.lower(F.trim("event_type")), EVENT_TYPES))
        .withColumn("cedis", cedis.try_cast("decimal(12,2)"))
    )

    signature = F.when(
        (F.trim("session_id") != "")
        & ~day_first
        & F.col("event_ts").isNotNull()
        & F.col("kind").isNotNull(),
        F.md5(
            F.concat_ws(
                "|",
                "session_id",
                "product_id",
                "kind",
                F.unix_seconds("event_ts").cast("string"),
            )
        ),
    )

    file_name = F.regexp_extract("file_path", r"([^/]+)$", 1)
    return df.select(
        F.lit(query_id).alias("query_id"),
        F.lit(batch_id).cast("long").alias("batch_id"),
        file_name.alias("source_file"),
        "line_no",
        F.regexp_extract(file_name, r"^events_(\d+)_", 1)
        .try_cast("long")
        .alias("file_seq"),
        "landed_at",
        F.when(F.col("is_malformed"), F.col("malformed_line"))
        .otherwise(as_written)
        .alias("raw_line"),
        "is_header",
        F.col("is_short").alias("is_malformed"),
        "is_too_long",
        F.when(
            ~F.col("is_short")
            & ~F.col("is_too_long")
            & (F.col("fields_in_line") > len(FIELDS)),
            F.col(f"wide.{wide[-1]}"),
        ).alias("extra_value"),
        "event_id",
        F.col("event_time").alias("event_time_raw"),
        "session_id",
        "customer_id",
        "product_id",
        F.col("category").alias("category_raw"),
        F.col("event_type").alias("event_type_raw"),
        F.col("quantity").alias("quantity_raw"),
        F.col("unit_price").alias("unit_price_raw"),
        "currency",
        "device",
        "city",
        F.col("event_ts").alias("event_time"),
        F.col("kind").alias("event_type"),
        one_of(folded, {c: [c.lower()] for c in CATEGORIES}).alias("category_feed"),
        F.expr("try_cast(quantity AS INT)").alias("quantity"),
        F.when(F.col("cedis") > 0, F.col("cedis")).alias("unit_price_ghs"),
        signature.alias("content_sig"),
    )


# ---------------------------------------------------------------- streaming query


def checkpoint_path():
    """One checkpoint per database, so a job pointed at another database never skips files as already read.
    The kloudkart checkpoint keeps the name it was created with."""
    database = os.environ["PGDATABASE"]
    name = "stream_events" if database == "kloudkart" else f"stream_events_{database}"
    return os.path.join(os.environ["CHECKPOINT_DIR"], name)


def make_batch_writer(spark):
    url = f"jdbc:postgresql://{os.environ['PGHOST']}:{os.environ['PGPORT']}/{os.environ['PGDATABASE']}"
    props = {
        "user": os.environ["PGUSER"],
        "password": os.environ["PGPASSWORD"],
        "driver": "org.postgresql.Driver",
        "batchsize": "5000",
        "reWriteBatchedInserts": "true",
    }

    def write_batch(df, batch_id):
        started, started_at = time.monotonic(), datetime.now(timezone.utc)
        query_id = df.sparkSession.sparkContext.getLocalProperty(
            "sql.streaming.queryId"
        )
        if not query_id:
            raise RuntimeError("no streaming query id; the batch cannot be keyed")
        with psycopg.connect() as conn:  # a failed attempt may have left rows
            conn.execute(CLEAR_STAGING, {"q": query_id, "b": batch_id})
        parse(df, query_id, batch_id).write.jdbc(
            url, "stg_events", mode="append", properties=props
        )
        staged = time.monotonic()
        counts = route_and_store(query_id, batch_id)
        ended = time.monotonic()
        if counts is None:
            print(f"batch {batch_id}: already processed, skipped", flush=True)
        else:
            print(
                f"batch {batch_id}: lines={counts[0]} inserted={counts[1]} set_aside={counts[2]} "
                f"seconds={ended - started:.2f} began={started_at:%H:%M:%S.%f} parse_and_stage={staged - started:.3f} "
                f"route_and_store={ended - staged - counts[3]:.3f} commit={counts[3]:.3f}",
                flush=True,
            )

    return write_batch


def log_triggers(query, last):
    """Prints Spark's own timing for each batch finished since `last`. Returns the newest batch id printed."""
    for p in query.recentProgress:
        if p.batchId > last and "addBatch" in p.durationMs:
            last = p.batchId
            print(
                f"trigger {last}: at={p.timestamp} "
                + " ".join(f"{k}={v}" for k, v in sorted(p.durationMs.items()))
                + " (ms)",
                flush=True,
            )
    return last


def run_until_stopped(query):
    """Waits for the query to end. On SIGTERM or SIGINT, lets the current batch finish, then stops."""
    asked, last = [], -1
    for s in (signal.SIGTERM, signal.SIGINT):
        signal.signal(s, lambda *_: asked.append(True))
    while not query.awaitTermination(1):  # raises if a batch failed
        last = log_triggers(query, last)
        if asked:
            print("stop requested", flush=True)
            while query.status["isTriggerActive"]:
                time.sleep(0.2)
            query.stop()
            return


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument(
        "--once", action="store_true", help="process what has landed, then stop"
    )
    ap.add_argument(
        "--trigger-seconds",
        type=float,
        default=float(os.environ.get("TRIGGER_SECONDS", "5")),
    )
    ap.add_argument(
        "--max-files",
        type=int,
        default=int(os.environ.get("MAX_FILES_PER_TRIGGER", "1000")),
    )
    args = ap.parse_args()

    spark = (
        SparkSession.builder.appName("kloudkart-stream-events")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.ansi.enabled", "true")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    writer = (
        read_landing(spark, os.environ["LANDING_DIR"], args.max_files)
        .writeStream.queryName("stream_events")
        .option("checkpointLocation", checkpoint_path())
        .foreachBatch(make_batch_writer(spark))
    )
    writer = (
        writer.trigger(availableNow=True)
        if args.once
        else writer.trigger(processingTime=f"{args.trigger_seconds} seconds")
    )
    query = writer.start()
    conf = spark.conf
    print(
        f"started: database={os.environ['PGDATABASE']} checkpoint={checkpoint_path()} query_id={query.id} mode={'once' if args.once else f'every {args.trigger_seconds} s'} "
        f"max_files={args.max_files} spark={spark.version} master={spark.sparkContext.master} "
        f"shuffle_partitions={conf.get('spark.sql.shuffle.partitions')} timezone={conf.get('spark.sql.session.timeZone')} "
        f"ansi={conf.get('spark.sql.ansi.enabled')} "
        f"driver_memory={spark.sparkContext.getConf().get('spark.driver.memory', 'default')}",
        flush=True,
    )
    run_until_stopped(query)
    print("stopped", flush=True)


if __name__ == "__main__":
    main()
