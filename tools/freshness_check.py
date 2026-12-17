#!/usr/bin/env python3
"""Emails a person when the live numbers stop being fresh, and again when they are fresh again.

lag = age of the oldest landed file that ingested_files does not list; 0 when none is waiting. Age counts from the
file's modification time, the landing time used everywhere in this project. Empty files are left out: they have no
lines to wait for.
    FIRE   lag above 60 s           one email
    CLEAR  lag at 30 s or below     one email
    in between, or no change        nothing is sent
The state is kept in a file, so a restart of this check neither repeats nor forgets an alert. An email that cannot
be sent leaves the state as it was, so the next check tries again. If the database cannot be read, the files known to
be ingested stay known and new ones count as waiting, so a database that stays down fires too.

Runs in its own container, so it survives a kill of the job or of the Spark container. See runbook.md, section 3.
Connection details come from the PG* variables. SMTP_HOST, SMTP_PORT, ALERT_TO and ALERT_FROM are optional.
"""
import argparse
import json
import os
import smtplib
import sys
import time
from datetime import datetime, timezone
from email.message import EmailMessage

import psycopg


def now_utc():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def landed(folder):
    """{file name: landing time} of the files the job would read."""
    with os.scandir(folder) as entries:
        return {e.name: s.st_mtime for e in entries
                if e.name.endswith(".csv") and e.name[0] not in "._" and (s := e.stat()).st_size > 0}


def check(folder, known):
    """(lag in seconds, files waiting, oldest file, database readable). Adds newly ingested files to `known`."""
    files = landed(folder)
    readable = True
    try:
        with psycopg.connect(connect_timeout=5, options="-c default_transaction_read_only=on -c statement_timeout=5000") as conn:
            known.update(r[0] for r in conn.execute("SELECT source_file FROM ingested_files WHERE source_file = ANY(%s)",
                                                    ([n for n in files if n not in known],)))
    except psycopg.Error as e:
        readable = False
        print(f"{now_utc()} cannot read the database: {type(e).__name__}", flush=True)     # no connection details
    waiting = {n: t for n, t in files.items() if n not in known}
    oldest = min(waiting, key=waiting.get, default=None)
    return (max(0.0, time.time() - waiting[oldest]) if oldest else 0.0), len(waiting), oldest, readable


def message(firing, lag, waiting, oldest, readable, state, args):
    m = EmailMessage()
    m["From"], m["To"] = os.environ.get("ALERT_FROM", "freshness@kloudkart.example"), os.environ.get("ALERT_TO", "oncall@kloudkart.example")
    database = os.environ["PGDATABASE"]
    if firing:
        m["Subject"] = f"STALE: the live scoreboard is {lag:.0f} s behind ({database})"
        m.set_content(f"""The live scoreboard has stopped being up to date.

Checked at:         {now_utc()}
Oldest file waiting: {oldest}, landed {lag:.0f} s ago
Files waiting:      {waiting}
Database readable:  {'yes' if readable else 'NO'}
Alert rule:         fires above {args.fire_above:g} s, clears at {args.clear_at:g} s or below

Do not use the last minutes of the scoreboard for decisions until the second email arrives.

First response: open runbook.md, run blocks A1 and A6, and use the table in section 2.
""")
    else:
        m["Subject"] = f"CLEARED: the live scoreboard is up to date again ({database})"
        m.set_content(f"""The live scoreboard is up to date again.

Checked at:     {now_utc()}
Lag now:        {lag:.0f} s, {waiting} file(s) waiting
Alert fired at: {state['since']}
Longest lag:    {state['max_lag']:.0f} s

Next: prove that nothing was lost or counted twice (runbook.md, section 4).
""")
    return m


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--state", required=True, help="file that keeps the alert state")
    ap.add_argument("--fire-above", type=float, default=60)
    ap.add_argument("--clear-at", type=float, default=30)
    ap.add_argument("--interval", type=float, default=10, help="seconds between checks")
    ap.add_argument("--once", action="store_true", help="one check, then stop")
    args = ap.parse_args()
    if args.clear_at >= args.fire_above:
        sys.exit("--clear-at must be below --fire-above")
    try:
        with open(args.state) as fh:
            state = json.load(fh)
    except FileNotFoundError:
        state = {"firing": False, "since": now_utc(), "max_lag": 0.0}

    known = set()
    while True:
        started = time.monotonic()
        try:
            lag, waiting, oldest, readable = check(os.environ["LANDING_DIR"], known)
            if state["firing"]:
                state["max_lag"] = max(state["max_lag"], lag)
            firing = lag > args.fire_above or (state["firing"] and lag > args.clear_at)
            change = ""
            if firing != state["firing"]:
                with smtplib.SMTP(os.environ.get("SMTP_HOST", "mailpit"), int(os.environ.get("SMTP_PORT", "1025")), timeout=10) as smtp:
                    smtp.send_message(message(firing, lag, waiting, oldest, readable, state, args))
                state = {"firing": firing, "since": now_utc(), "max_lag": lag}
                change = " FIRED, email sent" if firing else " CLEARED, email sent"
            with open(args.state + ".tmp", "w") as fh:
                json.dump(state, fh)
            os.replace(args.state + ".tmp", args.state)
            print(f"{now_utc()} lag={lag:.1f}s waiting={waiting} alert={'on' if firing else 'off'}{change}", flush=True)
        except OSError as e:                       # landing folder, state file or mail server; try again next time
            print(f"{now_utc()} CHECK FAILED: {type(e).__name__}: {e}", flush=True)
        if args.once:
            return
        time.sleep(max(0.0, args.interval - (time.monotonic() - started)))


if __name__ == "__main__":
    main()
