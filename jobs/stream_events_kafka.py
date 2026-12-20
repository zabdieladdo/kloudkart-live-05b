"""Streams the shopper-events topic into PostgreSQL. Spark 4.1.3 Structured Streaming, PostgreSQL 16.

The stretch entry point for the queue swap (decisions/ADR-005-queue-swap.md). Only the source differs from
jobs/stream_events.py: each message value is one CSV line, parsed with the same schema and passed to the same
parse(), routing and transactional write, imported unchanged.

Run inside the Spark container, with the broker started (docker compose --profile kafka up -d):
    spark-submit /opt/kloudkart/jobs/stream_events_kafka.py              # keeps running
    spark-submit /opt/kloudkart/jobs/stream_events_kafka.py --once       # reads what is on the topic, then stops
Stop it cleanly (finishes the batch in progress first):
    pkill -TERM -f '^python3 .*stream_events_kafka.py'

Boundary differences from the folder job:
  source_file  topic:partition:offset, offset padded to 12 digits so text order is offset order; line_no is 1
  landed_at    the message timestamp, not a file modification time
  header       none: the producer publishes data lines only
  checkpoint   $CHECKPOINT_DIR/stream_events_kafka_<database>, separate from the folder job's
Connection details come from PGHOST, PGPORT, PGDATABASE, PGUSER and PGPASSWORD, and are never printed.
"""

import argparse
import os

from feed_format import FIELDS
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from stream_events import CORRUPT, make_batch_writer, run_until_stopped

# Text order equals offset order up to 10^12 messages per partition.
OFFSET_DIGITS = 12


def read_topic(spark, bootstrap, topic, starting_offsets, max_offsets):
    """The columns jobs/stream_events.py parse() reads from the file source, built from each message."""
    reader = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
    )
    if max_offsets:
        reader = reader.option("maxOffsetsPerTrigger", max_offsets)
    fields = ", ".join(f"{c} STRING" for c in [*FIELDS, CORRUPT])
    line = F.from_csv(
        F.col("value").cast("string"),
        fields,
        # the file source's options; a line with other than 12 fields sets CORRUPT
        {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": CORRUPT, "escape": '"'},
    )
    reference = F.format_string(
        f"%s:%d:%0{OFFSET_DIGITS}d", "topic", "partition", "offset"
    )
    return (
        reader.load()
        .select(
            line.alias("line"),
            reference.alias("file_path"),
            F.col("offset").alias("block_start"),
            F.col("timestamp").alias("landed_at"),
        )
        .select("line.*", "file_path", "block_start", "landed_at")
    )


def checkpoint_path(name):
    """$CHECKPOINT_DIR/<name>, by default stream_events_kafka_<database>. A new name starts a new query: the
    same state as a lost checkpoint, without deleting one (ADR-005 section 2)."""
    name = name or f"stream_events_kafka_{os.environ['PGDATABASE']}"
    return os.path.join(os.environ["CHECKPOINT_DIR"], name)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument(
        "--once", action="store_true", help="read what is on the topic, then stop"
    )
    ap.add_argument(
        "--trigger-seconds",
        type=float,
        default=float(os.environ.get("TRIGGER_SECONDS", "5")),
    )
    ap.add_argument("--topic", default=os.environ.get("KAFKA_TOPIC", "shopper-events"))
    ap.add_argument(
        "--starting-offsets",
        default="earliest",
        help="used only when the checkpoint is new (ADR-005 section 2)",
    )
    ap.add_argument(
        "--max-offsets",
        type=int,
        default=int(os.environ.get("MAX_OFFSETS_PER_TRIGGER", "0")),
        help="messages per batch across partitions; 0 means no limit",
    )
    ap.add_argument(
        "--checkpoint-name", default="", help="folder under $CHECKPOINT_DIR"
    )
    args = ap.parse_args()
    checkpoint = checkpoint_path(args.checkpoint_name)

    spark = (
        SparkSession.builder.appName("kloudkart-stream-events-kafka")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.ansi.enabled", "true")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    source = read_topic(
        spark,
        os.environ["KAFKA_BOOTSTRAP"],
        args.topic,
        args.starting_offsets,
        args.max_offsets,
    )
    writer = (
        source.writeStream.queryName("stream_events_kafka")
        .option("checkpointLocation", checkpoint)
        .foreachBatch(make_batch_writer(spark))
    )
    writer = (
        writer.trigger(availableNow=True)
        if args.once
        else writer.trigger(processingTime=f"{args.trigger_seconds} seconds")
    )
    query = writer.start()
    print(
        f"started: database={os.environ['PGDATABASE']} checkpoint={checkpoint} query_id={query.id} "
        f"topic={args.topic} starting_offsets={args.starting_offsets} max_offsets={args.max_offsets or 'none'} "
        f"mode={'once' if args.once else f'every {args.trigger_seconds} s'} spark={spark.version}",
        flush=True,
    )
    run_until_stopped(query)
    print("stopped", flush=True)


if __name__ == "__main__":
    main()
