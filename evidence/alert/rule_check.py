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
                check.return_value = (lag, 1, "f", True)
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


if __name__ == "__main__":
    main()
