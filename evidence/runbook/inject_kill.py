"""Rehearsal only, plays the instructor: waits for a batch to be running, then kills the job with SIGKILL.
docker compose exec -T spark python3 - CHECKPOINT_FOLDER < evidence/runbook/inject_kill.py"""
import os, signal, subprocess, sys, time
from datetime import datetime, timezone
ck = sys.argv[1]
newest = lambda d: max((int(n) for n in os.listdir(f"{ck}/{d}") if n.isdigit()), default=-1)
while newest("offsets") > newest("commits"):      # let a batch already running finish
    time.sleep(0.005)
while newest("offsets") <= newest("commits"):
    time.sleep(0.005)
time.sleep(0.15)
pids = [int(p) for p in subprocess.run(["pgrep", "-f", "^python3 .*stream_events.py|SparkSubmit|pyspark"], capture_output=True, text=True).stdout.split() if int(p) != os.getpid()]
for p in pids:
    try: os.kill(p, signal.SIGKILL)
    except ProcessLookupError: pass
print(f"{datetime.now(timezone.utc):%FT%T.%fZ} SIGKILL sent to {pids}; batch started {newest('offsets')}, finished {newest('commits')}")
