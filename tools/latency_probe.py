#!/usr/bin/env python3
"""Lands canary files and times how long their rows take to become visible by query in PostgreSQL.

Runs in a one-off container built from the Spark image, which has psycopg. See tools/run_latency.sh:
    docker compose run --rm -T --no-deps --user "$(id -u)" --entrypoint python3 spark - --case warm ... < tools/latency_probe.py

One canary: valid view rows with unique ids (canary-...) and sessions, one known product, event_time = now in
UTC to the second. The file is written under a hidden temporary name in the landing folder (Spark ignores names
that start with a dot) and then renamed. Landed time = the file's mtime, read after the rename.

A separate connection asks every 250 ms, in one statement and so from one database state:
  raw    are all canary rows in raw_events?
  board  does the scoreboard row for their minute, category and type, less the other events stored for that
         same row, equal the canary count? (Feed events can move the same row during the load case.)
Visible time = the clock when the first positive answer has arrived. It is late by up to one poll interval.
CSV goes to stdout, progress to stderr. Exit 1 if a canary is not visible within the timeout.
"""

import argparse
import csv
import os
import sys
import time
import uuid
from datetime import datetime, timezone

import psycopg

POLL_SECONDS = 0.25
TIMEOUT_SECONDS = 120
HEADER = "event_id,event_time,session_id,customer_id,product_id,category,event_type,quantity,unit_price,currency,device,city"
COLUMNS = [
    "case",
    "run",
    "rows",
    "file",
    "cycle_offset_s",
    "landed_utc",
    "landed_epoch",
    "renamed_epoch",
    "raw_last_negative_epoch",
    "raw_visible_epoch",
    "board_visible_epoch",
    "raw_latency_s",
    "board_latency_s",
    "polls",
]

POLL = """
SELECT (SELECT count(*) FROM raw_events WHERE event_id = ANY(%(ids)s)),
       coalesce((SELECT n FROM scoreboard WHERE minute = %(minute)s AND category = %(category)s AND event_type = 'view'), 0)
       - (SELECT count(*) FROM raw_events WHERE date_trunc('minute', event_time) = %(minute)s
          AND category = %(category)s AND event_type = 'view' AND event_id NOT LIKE %(mine)s)
"""


def utc(t):
    return datetime.fromtimestamp(t, timezone.utc)


def land(folder, seq, rows, product, category):
    """Writes one canary file. Returns what the poll needs to recognise it."""
    token = f"canary-{uuid.uuid4().hex[:12]}"
    now = datetime.now(timezone.utc).replace(microsecond=0)
    ids = [f"{token}-{i:04d}" for i in range(rows)]
    body = "".join(
        f"{e},{now:%Y-%m-%d %H:%M:%S},s-{e},,{product},{category},view,1,10.00,GHS,desktop,Accra\r\n"
        for e in ids
    )
    name = f"events_{seq:06d}_{now:%Y%m%dT%H%M%S}.csv"
    temp, final = os.path.join(folder, f".{name}.tmp"), os.path.join(folder, name)
    with open(temp, "w", newline="") as fh:
        fh.write(HEADER + "\r\n" + body)
    os.rename(temp, final)
    renamed = time.time()
    return (
        name,
        os.stat(final).st_mtime_ns / 1e9,
        renamed,
        {
            "ids": ids,
            "mine": token + "-%",
            "category": category,
            "minute": now.replace(second=0),
        },
    )


def wait_visible(conn, want, rows):
    """Polls on a fixed 250 ms grid until both answers are yes."""
    raw = board = None
    negative, polls, due = None, 0, time.time()
    stop = due + TIMEOUT_SECONDS
    while raw is None or board is None:
        seen, moved = conn.execute(POLL, want).fetchone()
        now, polls = time.time(), polls + 1
        if raw is None:
            if seen == rows:
                raw = now
            else:
                negative = now
        if board is None and moved == rows:
            board = now
        if now > stop:
            return None
        due += POLL_SECONDS
        time.sleep(max(0.0, due - time.time()))
    return negative, raw, board, polls


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--case", required=True)
    ap.add_argument("--rows", type=int, required=True)
    ap.add_argument(
        "--offsets",
        default="",
        help="seconds after the start at which each canary lands, comma separated; "
        "the start is the next whole multiple of 5 s. Empty: one canary at once",
    )
    ap.add_argument(
        "--first-seq", type=int, required=True, help="number for the first file name"
    )
    args = ap.parse_args()
    folder = os.environ["LANDING_DIR"]

    with psycopg.connect(autocommit=True) as setup:
        product, category = setup.execute(
            "SELECT product_id, category FROM product_category ORDER BY product_id LIMIT 1"
        ).fetchone()
    with psycopg.connect(
        autocommit=True, options="-c timezone=UTC -c default_transaction_read_only=on"
    ) as poll:
        poll.execute("SELECT 1")
        base = (time.time() // 5 + 1) * 5
        times = (
            [base + float(x) for x in args.offsets.split(",")]
            if args.offsets
            else [0.0]
        )
        out = csv.writer(sys.stdout, lineterminator="\n")
        out.writerow(COLUMNS)
        for run, at in enumerate(times, 1):
            time.sleep(max(0.0, at - time.time()))
            name, landed, renamed, want = land(
                folder, args.first_seq + run - 1, args.rows, product, category
            )
            got = wait_visible(poll, want, args.rows)
            if got is None:
                sys.exit(
                    f"{args.case} run {run}: {name} not visible after {TIMEOUT_SECONDS} s"
                )
            negative, raw, board, polls = got
            out.writerow(
                [
                    args.case,
                    run,
                    args.rows,
                    name,
                    f"{landed % 5:.3f}",
                    utc(landed).isoformat(timespec="milliseconds"),
                    f"{landed:.3f}",
                    f"{renamed:.3f}",
                    f"{negative:.3f}" if negative else "",
                    f"{raw:.3f}",
                    f"{board:.3f}",
                    f"{raw - landed:.3f}",
                    f"{board - landed:.3f}",
                    polls,
                ]
            )
            sys.stdout.flush()
            print(
                f"{args.case} run {run}: rows={args.rows} raw={raw - landed:.2f}s board={board - landed:.2f}s",
                file=sys.stderr,
                flush=True,
            )


if __name__ == "__main__":
    main()
