#!/usr/bin/env python3
"""Emails a person when the live numbers stop being fresh, reminds them while they stay stale, and tells them when
they are fresh again.

lag = age of the oldest landed file that ingested_files does not list; 0 when none is waiting. Age counts from the
file's modification time, the landing time used everywhere in this project. Empty files are left out: they have no
lines to wait for.

Rule (each value is a setting: an environment variable, or the option of the same name, which wins):
    FIRE      lag above ALERT_FIRE_ABOVE_S (default 30 s)                          one email
    REMIND    still firing ALERT_REMIND_EVERY_S after the last email (default 600)  one email each time
    CLEAR     lag at ALERT_CLEAR_AT_S or below (default 15 s) on ALERT_CLEAR_CHECKS
              consecutive checks (default 2)                                        one email
    checks every ALERT_INTERVAL_S (default 10 s); anything else sends nothing, so the alert does not flap.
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
        return {
            e.name: s.st_mtime
            for e in entries
            if e.name.endswith(".csv")
            and e.name[0] not in "._"
            and (s := e.stat()).st_size > 0
        }


def check(folder, known):
    """(lag in seconds, files waiting, oldest file, database readable). Adds newly ingested files to `known`."""
    files = landed(folder)
    readable = True
    try:
        with psycopg.connect(
            connect_timeout=5,
            options="-c default_transaction_read_only=on -c statement_timeout=5000",
        ) as conn:
            known.update(
                r[0]
                for r in conn.execute(
                    "SELECT source_file FROM ingested_files WHERE source_file = ANY(%s)",
                    ([n for n in files if n not in known],),
                )
            )
    except psycopg.Error as e:
        readable = False
        print(
            f"{now_utc()} cannot read the database: {type(e).__name__}", flush=True
        )  # no connection details
    waiting = {n: t for n, t in files.items() if n not in known}
    oldest = min(waiting, key=waiting.get, default=None)
    return (
        (max(0.0, time.time() - waiting[oldest]) if oldest else 0.0),
        len(waiting),
        oldest,
        readable,
    )


def message(kind, lag, waiting, oldest, readable, state, args):
    m = EmailMessage()
    m["From"], m["To"] = (
        os.environ.get("ALERT_FROM", "freshness@kloudkart.example"),
        os.environ.get("ALERT_TO", "oncall@kloudkart.example"),
    )
    database = os.environ["PGDATABASE"]
    if kind in ("FIRED", "REMINDER"):
        again = "STILL FIRING" if kind == "REMINDER" else "FIRING"
        m["Subject"] = (
            f"{again}: the live scoreboard is {lag:.0f} s behind ({database})"
        )
        m.set_content(f"""The live scoreboard {"is still not" if kind == "REMINDER" else "has stopped being"} up to date.

Checked at:         {now_utc()}
Oldest file waiting: {oldest}, landed {lag:.0f} s ago
Files waiting:      {waiting}
Database readable:  {"yes" if readable else "NO"}
Alert fired at:     {state.get("since") if kind == "REMINDER" else now_utc()}
Alert rule:         fires above {args.fire_above:g} s; clears at {args.clear_at:g} s or below on {args.clear_checks} checks in a row;
                    reminds every {args.remind_every:g} s while firing; checks every {args.interval:g} s

Do not use the last minutes of the scoreboard for decisions until the second email arrives.

First response: open runbook.md, run blocks A1 and A6, and use the table in section 2.
""")
    else:
        m["Subject"] = f"CLEARED: the live scoreboard is up to date again ({database})"
        m.set_content(f"""The live scoreboard is up to date again.

Checked at:     {now_utc()}
Lag now:        {lag:.0f} s, {waiting} file(s) waiting
Alert fired at: {state["since"]}
Longest lag:    {state["max_lag"]:.0f} s

Next: prove that nothing was lost or counted twice (runbook.md, section 4).
""")
    return m


def setting(name, default, kind=float):
    return kind(os.environ.get(name, default))


def main():
    ap = argparse.ArgumentParser(
        description="Freshness alert. Defaults come from the ALERT_* environment variables."
    )
    ap.add_argument("--state", required=True, help="file that keeps the alert state")
    ap.add_argument(
        "--fire-above",
        type=float,
        default=setting("ALERT_FIRE_ABOVE_S", 30),
        help="seconds (ALERT_FIRE_ABOVE_S)",
    )
    ap.add_argument(
        "--clear-at",
        type=float,
        default=setting("ALERT_CLEAR_AT_S", 15),
        help="seconds (ALERT_CLEAR_AT_S)",
    )
    ap.add_argument(
        "--clear-checks",
        type=int,
        default=setting("ALERT_CLEAR_CHECKS", 2, int),
        help="checks in a row (ALERT_CLEAR_CHECKS)",
    )
    ap.add_argument(
        "--remind-every",
        type=float,
        default=setting("ALERT_REMIND_EVERY_S", 600),
        help="seconds (ALERT_REMIND_EVERY_S)",
    )
    ap.add_argument(
        "--interval",
        type=float,
        default=setting("ALERT_INTERVAL_S", 10),
        help="seconds between checks (ALERT_INTERVAL_S)",
    )
    ap.add_argument("--once", action="store_true", help="one check, then stop")
    args = ap.parse_args()
    if (
        args.clear_at >= args.fire_above
        or args.clear_checks < 1
        or args.interval <= 0
        or args.remind_every <= 0
    ):
        sys.exit(
            "need --clear-at below --fire-above, --clear-checks of 1 or more, and positive --interval and --remind-every"
        )
    print(
        f"{now_utc()} started: fire above {args.fire_above:g} s, clear at {args.clear_at:g} s or below on "
        f"{args.clear_checks} checks in a row, remind every {args.remind_every:g} s, check every {args.interval:g} s",
        flush=True,
    )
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
            new = dict(state)
            kind = None
            if not state["firing"]:
                if lag > args.fire_above:
                    kind = "FIRED"
                    new = {
                        "firing": True,
                        "since": now_utc(),
                        "max_lag": lag,
                        "clear_streak": 0,
                        "last_email": time.time(),
                    }
            else:
                new["max_lag"] = max(state.get("max_lag", 0.0), lag)
                new["clear_streak"] = (
                    state.get("clear_streak", 0) + 1 if lag <= args.clear_at else 0
                )
                if new["clear_streak"] >= args.clear_checks:
                    kind = "CLEARED"
                elif time.time() - state.get("last_email", 0) >= args.remind_every:
                    kind = "REMINDER"
                    new["last_email"] = time.time()
            if kind:
                with smtplib.SMTP(
                    os.environ.get("SMTP_HOST", "mailpit"),
                    int(os.environ.get("SMTP_PORT", "1025")),
                    timeout=10,
                ) as smtp:
                    smtp.send_message(
                        message(kind, lag, waiting, oldest, readable, new, args)
                    )
                if kind == "CLEARED":
                    new = {"firing": False, "since": now_utc(), "max_lag": lag}
            state = new
            with open(args.state + ".tmp", "w") as fh:
                json.dump(state, fh)
            os.replace(args.state + ".tmp", args.state)
            streak = (
                f" clear_checks={state['clear_streak']}/{args.clear_checks}"
                if state["firing"]
                else ""
            )
            print(
                f"{now_utc()} lag={lag:.1f}s waiting={waiting} alert={'on' if state['firing'] else 'off'}{streak}"
                f"{f' {kind}, email sent' if kind else ''}",
                flush=True,
            )
        except (
            OSError
        ) as e:  # landing folder, state file or mail server; try again next time
            print(f"{now_utc()} CHECK FAILED: {type(e).__name__}: {e}", flush=True)
        if args.once:
            return
        time.sleep(max(0.0, args.interval - (time.monotonic() - started)))


if __name__ == "__main__":
    main()
