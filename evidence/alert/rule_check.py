"""Run python3 evidence/alert/rule_check.py to verify notifications without sending mail."""

import importlib.util
import os
import sys
import types
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch


def main():
    path = Path(__file__).resolve().parents[2] / "tools" / "freshness_check.py"
    spec = importlib.util.spec_from_file_location("freshness_check", path)
    monitor = importlib.util.module_from_spec(spec)
    with patch.dict(sys.modules, {"psycopg": types.SimpleNamespace(Error=Exception)}):
        spec.loader.exec_module(monitor)
    lags = [0, 25, 31, 40, 14, 20, 14, 14, 14] + [50] * 71 + [10, 10, 0]
    notifications = []
    with TemporaryDirectory() as folder:
        state = Path(folder) / "state.json"
        with (
            patch.dict(
                os.environ, {"PGDATABASE": "t", "LANDING_DIR": folder}, clear=True
            ),
            patch.object(sys, "argv", ["rule_check", "--state", str(state), "--once"]),
            patch.object(monitor.smtplib, "SMTP") as smtp,
            patch.object(monitor.time, "time") as clock,
            patch.object(monitor, "check") as check,
        ):
            send = smtp.return_value.__enter__.return_value.send_message
            for index, lag in enumerate(lags):
                seconds = index * 10
                clock.return_value = seconds
                check.return_value = (lag, {"f": 0}, "f", True, None, 0.0, {}, seconds)
                send.reset_mock()
                monitor.main()
                for call in send.call_args_list:
                    subject = call.args[0]["Subject"]
                    notifications.append((seconds, subject.split(":")[0]))
                    print(f"t={seconds}s lag={lag} -> {subject}")
    expected = [
        (20, "FIRING"),
        (70, "CLEARED"),
        (90, "FIRING"),
        (690, "STILL FIRING"),
        (810, "CLEARED"),
    ]
    if notifications != expected:
        raise AssertionError(f"Expected {expected}, got {notifications}")
    print("emails:", len(notifications))
    check_late_completion(monitor)


def check_late_completion(monitor):
    """Each --once run reloads disk state. Exercise the real polling logic with fake I/O."""
    with TemporaryDirectory() as folder:
        state = Path(folder) / "state.json"
        with (
            patch.dict(
                os.environ, {"PGDATABASE": "t", "LANDING_DIR": folder}, clear=True
            ),
            patch.object(sys, "argv", ["rule_check", "--state", str(state), "--once"]),
            patch.object(monitor.smtplib, "SMTP") as smtp,
            patch.object(monitor.time, "time") as clock,
            patch.object(
                monitor, "landed", return_value={"old.csv": 10.0, "new.csv": 100.0}
            ),
            patch.object(monitor.psycopg, "connect", create=True) as connect,
        ):
            send = smtp.return_value.__enter__.return_value.send_message
            execute = connect.return_value.__enter__.return_value.execute

            def poll(now, rows):
                clock.return_value = now
                execute.return_value = rows
                monitor.main()

            historical = [("old.csv", 55.0)]
            poll(129, historical)
            if send.called:
                raise AssertionError("Historical file or 29 s wait triggered an alert")
            completed = historical + [("new.csv", 35.0)]
            send.side_effect = OSError("simulated SMTP outage")
            poll(139, completed)
            send.side_effect = None
            send.reset_mock()
            poll(149, completed)
            if (
                send.call_count != 1
                or "35.000 s" not in send.call_args.args[0].get_content()
            ):
                raise AssertionError("Missed late completion after retry")
            poll(159, completed)
            execute.side_effect = monitor.psycopg.Error("simulated read failure")
            poll(169, completed)
            execute.side_effect = None
            poll(179, completed)
            if send.call_count != 1:
                raise AssertionError("Repeated or prematurely cleared alert")
            poll(189, completed)
            poll(199, completed)
            labels = [
                call.args[0]["Subject"].split(":")[0] for call in send.call_args_list
            ]
            if labels != ["FIRING", "CLEARED"]:
                raise AssertionError(labels)
            print(
                "PASS: 29 s waiting, 35 s completion, retry, restart, database outage, clear"
            )


if __name__ == "__main__":
    main()
