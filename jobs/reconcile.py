"""Compares PostgreSQL with the oracle's expected outcome for every line in landing/.

The oracle runs on the host (tools/ is not mounted in the container) and is piped in. From the repo root:
    python3 -I tools/oracle.py ./landing --lines \\
        | docker compose exec -T spark python3 /opt/kloudkart/jobs/reconcile.py

Add --final-state to check only what the tables hold (sections 2 and 3) and skip the batch counters. Use
it after a replay or a checkpoint reset, when lines are read more than once and the counters grow.

Read-only. Prints every check and exits 1 if any differs. Run it while the job is stopped or idle: files
that land between the oracle and the query show up as differences.
"""

import argparse
import csv
import hashlib
import sys
from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal

import psycopg

COUNTS = {
    "header_line": "headers"
}  # oracle name -> processed_batches column, where they differ
REASONS = [
    "truncated_row",
    "unexpected_columns",
    "missing_event_id",
    "bad_event_time",
    "unmapped_value",
    "invalid_purchase_quantity",
    "id_reused",
    "suspected_content_duplicate",
]
OUTCOMES = [
    "header_line",
    *REASONS[:6],
    "dup_id",
    *REASONS[6:],
    "dup_quarantined",
    "inserted",
]

failed = 0


def check(name, ok, detail=""):
    global failed
    failed += not ok
    print(f"  {'OK  ' if ok else 'DIFF'} {name}{': ' + detail if detail else ''}")


def same_rows(name, expected, actual):
    missing, extra = expected - actual, actual - expected
    check(
        name,
        not missing and not extra,
        f"expected={len(expected)} actual={len(actual)} missing={len(missing)} unexpected={len(extra)}",
    )
    for label, rows in (("missing", missing), ("unexpected", extra)):
        for row in sorted(rows, key=str)[:5]:
            print(f"         {label}: {row}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument(
        "--final-state", action="store_true", help="skip the batch counters"
    )
    final_state = ap.parse_args().final_state
    csv.field_size_limit(10_000_000)
    lines = list(csv.DictReader(sys.stdin))
    if not lines:
        sys.exit("no oracle lines on stdin")
    want = Counter(x["outcome"] for x in lines)

    with psycopg.connect(
        options="-c timezone=UTC -c default_transaction_read_only=on"
    ) as conn:
        conn.isolation_level = (
            psycopg.IsolationLevel.REPEATABLE_READ
        )  # every check sees one state

        def fetch_rows(sql):
            return conn.execute(sql).fetchall()

        print(
            "1. Batch counts against the oracle"
            + (": skipped (--final-state)" if final_state else "")
        )
        if not final_state:
            cols = [COUNTS.get(o, o) for o in OUTCOMES]
            got = dict(
                zip(
                    OUTCOMES,
                    fetch_rows(
                        "SELECT "
                        + ", ".join(f"coalesce(sum({c}), 0)" for c in cols)
                        + " FROM processed_batches"
                    )[0],
                )
            )
            for o in OUTCOMES:
                check(o, got[o] == want[o], f"oracle={want[o]} postgres={got[o]}")
            n_batches, n_lines = fetch_rows(
                "SELECT count(*), coalesce(sum(lines), 0) FROM processed_batches"
            )[0]
            check(
                "lines",
                n_lines == len(lines),
                f"oracle={len(lines)} postgres={n_lines} batches={n_batches}",
            )
        bad = fetch_rows(
            "SELECT count(*) FROM batch_reconciliation WHERE unaccounted <> 0"
        )[0][0]
        check("batches with unaccounted lines", bad == 0, str(bad))

        print("2. Stored rows against the oracle, line by line")
        same_rows(
            "raw_events: id, file, line, time, type, category, source, price, quantity, extra value",
            {
                (
                    x["event_id"],
                    x["source_file"],
                    int(x["line_no"]),
                    datetime.fromisoformat(x["event_time"]).replace(
                        tzinfo=timezone.utc
                    ),
                    x["event_type"],
                    x["category"],
                    x["category_source"],
                    Decimal(x["price_ghs"]) if x["price_ghs"] else None,
                    int(x["quantity"]) if x["quantity"] else None,
                    x["extra_value"] or None,
                )
                for x in lines
                if x["outcome"] == "inserted"
            },
            set(
                fetch_rows(
                    "SELECT event_id, source_file, source_line, event_time, event_type, category, "
                    "category_source, unit_price_ghs, quantity, extra_value FROM raw_events"
                )
            ),
        )
        same_rows(
            "quarantine_events: reason, file, line, hash of the original text",
            {
                (
                    x["outcome"],
                    x["source_file"],
                    int(x["line_no"]),
                    hashlib.md5(x["raw_line"].encode()).hexdigest(),
                )
                for x in lines
                if x["outcome"] in REASONS
            },
            set(
                fetch_rows(
                    "SELECT reason, source_file, line_no, md5(raw_line) FROM quarantine_events"
                )
            ),
        )

        print("3. PostgreSQL against itself")
        same_rows(
            "scoreboard = raw_events by minute, category, event_type",
            set(
                fetch_rows(
                    "SELECT date_trunc('minute', event_time), category, event_type, count(*) FROM raw_events GROUP BY 1, 2, 3"
                )
            ),
            set(fetch_rows("SELECT minute, category, event_type, n FROM scoreboard")),
        )
        same_rows(
            "late_arrivals = raw_events more than 300 s late",
            set(
                fetch_rows(
                    "SELECT event_id, landed_at - event_time > interval '1800 s' FROM raw_events "
                    "WHERE landed_at - event_time > interval '300 s'"
                )
            ),
            set(fetch_rows("SELECT event_id, beyond_threshold FROM late_arrivals")),
        )
        mixed = fetch_rows(
            "SELECT count(*) FROM raw_events WHERE (quantity IS NULL) <> is_quantity_invalid"
        )[0][0]
        check(
            "quantity is NULL exactly when it is flagged invalid",
            mixed == 0,
            str(mixed),
        )
        price_errors = fetch_rows(
            """SELECT count(*) FROM raw_events
               WHERE (unit_price_ghs IS NULL) <> is_price_unusable
                  OR unit_price_ghs <= 0
                  OR (unit_price_ghs IS NOT NULL AND currency NOT IN ('GHS','GHp'))
                  OR is_price_converted <> (currency = 'GHp' AND unit_price_ghs IS NOT NULL)"""
        )[0][0]
        check(
            "price flags and currency agree with stored values",
            price_errors == 0,
            str(price_errors),
        )
        left = fetch_rows("SELECT count(*) FROM stg_events")[0][0]
        check("staging is empty", left == 0, str(left))

        print("Scoreboard totals")
        for row in fetch_rows(
            "SELECT event_type, sum(n) FROM scoreboard GROUP BY 1 ORDER BY 1"
        ):
            print(f"  {row[0]:12s} {row[1]}")
        logged, beyond = fetch_rows(
            "SELECT count(*), count(*) FILTER (WHERE beyond_threshold) FROM late_arrivals"
        )[0]
        print(f"  late_arrivals: logged={logged} beyond_threshold={beyond}")

    print(f"RESULT: {'PASS' if not failed else f'FAIL, {failed} checks differ'}")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
