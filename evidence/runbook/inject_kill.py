"""Interrupt one isolated rehearsal writer during a batch.

docker compose exec -T spark python3 - CHECKPOINT_FOLDER < evidence/runbook/inject_kill.py
Only use a disposable rehearsal database. The operator must confirm the pair.
"""

import argparse
import os
import signal
import time
from datetime import datetime, timezone
from pathlib import Path


def latest_batch_id(directory):
    """Ignore checkpoint checksum files."""
    return max(
        (int(item.name) for item in directory.iterdir() if item.name.isdigit()),
        default=-1,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("checkpoint", type=Path)
    parser.add_argument("--timeout", type=float, default=120)
    args = parser.parse_args()
    database = os.environ["PGDATABASE"]
    expected = Path(os.environ["CHECKPOINT_DIR"]) / f"stream_events_{database}"
    if (
        not database.startswith("kloudkart_rb")
        or args.checkpoint.resolve() != expected.resolve()
    ):
        parser.error(
            "Use a separate kloudkart_rb rehearsal database and matching checkpoint"
        )
    offsets = args.checkpoint / "offsets"
    commits = args.checkpoint / "commits"
    deadline = time.monotonic() + args.timeout

    def wait_for_batch(active):
        while time.monotonic() < deadline:
            if (latest_batch_id(offsets) > latest_batch_id(commits)) == active:
                return
            time.sleep(0.005)
        raise TimeoutError("No suitable batch observed")

    wait_for_batch(False)
    wait_for_batch(True)
    time.sleep(0.15)
    writers = []
    for process in Path("/proc").glob("[0-9]*"):
        try:
            command = (process / "cmdline").read_bytes().split(b"\\0")
            if (
                not Path(os.fsdecode(command[0])).name.startswith("python")
                or b"/opt/kloudkart/jobs/stream_events.py" not in command
            ):
                continue
            environment = (process / "environ").read_bytes().split(b"\\0")
            if f"PGDATABASE={database}".encode() in environment:
                writers.append(int(process.name))
        except (FileNotFoundError, PermissionError, ProcessLookupError):
            continue
    started = latest_batch_id(offsets)
    finished = latest_batch_id(commits)
    if len(writers) != 1 or started <= finished:
        raise SystemExit(
            "Need exactly one matching writer and an in-flight batch. No signal sent."
        )
    os.kill(writers[0], signal.SIGKILL)
    print(
        f"{datetime.now(timezone.utc):%FT%T.%fZ} SIGKILL sent to {writers}; batch started {started}, finished {finished}"
    )


if __name__ == "__main__":
    main()
