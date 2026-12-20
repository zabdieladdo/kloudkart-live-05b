#!/usr/bin/env python3
"""The same ingest as jobs/stream_events.py in one plain Python process, without Spark: the alternative that
ADR-004 compares. Python 3.10, psycopg 3.

Every 5 s it lists the landing folder, parses the new files with the csv module, bulk-loads the lines into
stg_events with COPY, and calls the same route_and_store() as the Spark job. So the rules after parsing, the single
transaction and the duplicate safety are the same code.

It has no checkpoint. A file is new when ingested_files does not list it, and that row is written in the same
transaction as the file's events, so files and events cannot disagree. A batch that fails stores nothing; the
next start finds its files still unlisted and takes them again.

Runs in the Spark container, for the same 2 CPU / 4 GB limit:
    docker compose exec -T spark bash -c 'cat > /tmp/single_process_ingest.py' < tools/single_process_ingest.py
    docker compose exec -T spark python3 /tmp/single_process_ingest.py            # --once takes what has landed and stops
Stop it cleanly with SIGTERM. It must not run beside the Spark job on the same database.
"""

import argparse
import csv
import hashlib
import os
import re
import signal
import sys
import time
from datetime import datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation

import psycopg

sys.path.insert(0, os.environ.get("KK_JOBS_DIR", "/opt/kloudkart/jobs"))
from feed_format import CATEGORIES, EVENT_TYPES, FIELDS, is_header, width_outcomes
from routing import CLEAR_STAGING, route_and_store

QUERY_ID = "single-process"
UTC = timezone.utc
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
KIND = {
    spelling: kind for kind, spellings in EVENT_TYPES.items() for spelling in spellings
}
CATEGORY = {c.lower(): c for c in CATEGORIES}
COLUMNS = [
    "query_id",
    "batch_id",
    "source_file",
    "line_no",
    "file_seq",
    "landed_at",
    "raw_line",
    "is_header",
    "is_malformed",
    "is_too_long",
    "extra_value",
    "event_id",
    "event_time_raw",
    "session_id",
    "customer_id",
    "product_id",
    "category_raw",
    "event_type_raw",
    "quantity_raw",
    "unit_price_raw",
    "currency",
    "device",
    "city",
    "event_time",
    "event_type",
    "category_feed",
    "quantity",
    "unit_price_ghs",
    "content_sig",
]

SPACED = re.compile(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d")
OFFSET = re.compile(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(Z|[+-]\d\d:\d\d)")
DAY_FIRST = re.compile(r"\d\d/\d\d/\d{4} \d\d:\d\d")
WHOLE = re.compile(r"[+-]?\d+")
NUMBER = re.compile(r"[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?")


def read_time(v):
    """UTC time, or None. The formats are the ones the Spark job reads."""
    try:
        if SPACED.fullmatch(v):
            return datetime.fromisoformat(v).replace(tzinfo=UTC)
        if OFFSET.fullmatch(v):
            return datetime.fromisoformat(v.replace("Z", "+00:00")).astimezone(UTC)
        if v.isascii() and v.isdigit() and len(v) in (10, 13):
            return EPOCH + (
                timedelta(milliseconds=int(v))
                if len(v) == 13
                else timedelta(seconds=int(v))
            )
        if DAY_FIRST.fullmatch(v):
            return datetime.strptime(v, "%d/%m/%Y %H:%M").replace(tzinfo=UTC)
    except (ValueError, OverflowError):
        pass
    return None


def read_cedis(price, currency):
    """Price in cedis to two places, or None when it cannot be read, is not positive or does not fit the column."""
    if currency not in ("GHS", "GHp") or not NUMBER.fullmatch(price.strip()):
        return None
    try:
        v = Decimal(price.strip())
    except InvalidOperation:
        return None
    if not 0 < v < 10**14:
        return None
    v = v.quantize(Decimal("0.0001"), ROUND_HALF_UP) / (100 if currency == "GHp" else 1)
    v = v.quantize(Decimal("0.01"), ROUND_HALF_UP)
    return v if 0 < v < 10**10 else None


def parse_file(path, name, landed_at, batch_id):
    """One tuple per physical line, in the order of COLUMNS."""
    with open(path, encoding="utf-8", errors="replace", newline="") as fh:
        lines = (
            fh.read()
            .replace("\x00", "")
            .replace("\r\n", "\n")
            .replace("\r", "\n")
            .split("\n")
        )
    if lines and lines[-1] == "":
        lines.pop()
    rows = list(csv.reader(lines))
    if len(rows) != len(lines):  # an unclosed quote joined lines: read each on its own
        rows = [next(csv.reader([line]), []) for line in lines]
    m = re.match(r"events_(\d+)_", name)
    seq = int(m.group(1)) if m else None
    header_width = len(rows[0]) if rows and is_header(rows[0]) else len(FIELDS)
    for n, (values, text) in enumerate(zip(rows, lines), 1):
        short, long = width_outcomes(len(values), header_width)
        extra = (
            values[len(FIELDS)] or None
            if not short and not long and len(values) > len(FIELDS)
            else None
        )
        f = (values + [""] * len(FIELDS))[: len(FIELDS)]
        (
            _event_id,
            time_raw,
            session,
            _customer,
            product,
            category,
            kind_raw,
            quantity,
            price,
            currency,
            _device,
            _city,
        ) = f
        at, kind = read_time(time_raw), KIND.get(kind_raw.strip(" ").lower())
        folded = re.sub(r"\s+", " ", category.strip(" ").lower().replace("&", "and"))
        count = int(quantity) if WHOLE.fullmatch(quantity.strip()) else None
        signature = None
        if session.strip(" ") and at and kind and not DAY_FIRST.fullmatch(time_raw):
            signature = hashlib.md5(
                f"{session}|{product}|{kind}|{(at - EPOCH) // timedelta(seconds=1)}".encode()
            ).hexdigest()
        yield (
            QUERY_ID,
            batch_id,
            name,
            n,
            seq,
            landed_at,
            text,
            is_header(values),
            short,
            long,
            extra,
            *f,
            at,
            kind,
            CATEGORY.get(folded),
            count if count is not None and -(2**31) <= count < 2**31 else None,
            read_cedis(price, currency),
            signature,
        )


def new_files(folder, seen, limit):
    """Files not ingested yet, oldest first: (mtime in ms, name)."""
    with os.scandir(folder) as entries:
        found = [
            (e.stat().st_mtime_ns // 1_000_000, e.name)
            for e in entries
            if e.name.endswith(".csv") and e.name[0] not in "._" and e.name not in seen
        ]
    return sorted(found)[:limit]


def ingest(folder, files, batch_id):
    started, started_at = time.monotonic(), datetime.now(UTC)
    with psycopg.connect() as conn, conn.cursor() as cur:
        cur.execute(
            CLEAR_STAGING, {"q": QUERY_ID, "b": batch_id}
        )  # a failed attempt may have left rows
        with cur.copy(f"COPY stg_events ({', '.join(COLUMNS)}) FROM STDIN") as copy:
            for ms, name in files:
                for row in parse_file(
                    os.path.join(folder, name),
                    name,
                    EPOCH + timedelta(milliseconds=ms),
                    batch_id,
                ):
                    copy.write_row(row)
    staged = time.monotonic()
    lines, inserted, set_aside, commit = route_and_store(QUERY_ID, batch_id)
    ended = time.monotonic()
    print(
        f"batch {batch_id}: lines={lines} inserted={inserted} set_aside={set_aside} seconds={ended - started:.2f} "
        f"began={started_at:%H:%M:%S.%f} parse_and_stage={staged - started:.3f} "
        f"route_and_store={ended - staged - commit:.3f} commit={commit:.3f}",
        flush=True,
    )


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument(
        "--once", action="store_true", help="process what has landed, then stop"
    )
    ap.add_argument("--trigger-seconds", type=float, default=5.0)
    ap.add_argument("--max-files", type=int, default=1000)
    args = ap.parse_args()
    folder, asked = os.environ["LANDING_DIR"], []
    for s in (signal.SIGTERM, signal.SIGINT):
        signal.signal(s, lambda *_: asked.append(True))

    with psycopg.connect() as conn:
        seen = {r[0] for r in conn.execute("SELECT source_file FROM ingested_files")}
        batch_id = conn.execute(
            "SELECT coalesce(max(batch_id), -1) + 1 FROM processed_batches WHERE query_id = %s",
            (QUERY_ID,),
        ).fetchone()[0]
    print(
        f"started: database={os.environ['PGDATABASE']} files_already_ingested={len(seen)} next_batch={batch_id} "
        f"mode={'once' if args.once else f'every {args.trigger_seconds} s'} max_files={args.max_files} python={sys.version.split()[0]}",
        flush=True,
    )
    while not asked:
        tick = time.time()
        files = new_files(folder, seen, args.max_files)
        if files:
            ingest(folder, files, batch_id)
            seen.update(name for _, name in files)
            batch_id += 1
        elif args.once:
            break
        if not args.once:  # next multiple of the interval; at once when it has passed
            due = (tick // args.trigger_seconds + 1) * args.trigger_seconds
            while not asked and time.time() < due:
                time.sleep(min(0.2, max(0.0, due - time.time())))
    print("stopped", flush=True)


if __name__ == "__main__":
    main()
