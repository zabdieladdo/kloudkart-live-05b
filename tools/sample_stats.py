#!/usr/bin/env python3
"""Writes docker stats for the given containers about once a second. Host, standard library only.

Usage:  python3 tools/sample_stats.py PHASE_FILE OUT.csv CONTAINER...
Each row is labelled with the current text of PHASE_FILE. Stops when PHASE_FILE is deleted.
"""

import argparse
import csv
import json
import re
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path

UNIT = {"B": 1 / 1048576, "KiB": 1 / 1024, "MiB": 1.0, "GiB": 1024.0}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase_file", type=Path)
    parser.add_argument("out")
    parser.add_argument("names", nargs="+")
    args = parser.parse_args()
    phase_file, out, names = args.phase_file, args.out, args.names
    stream = subprocess.Popen(
        ["docker", "stats", "--format", "{{json .}}", *names],
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        last = dict.fromkeys(names, 0.0)
        with open(out, "w", newline="") as fh:
            w = csv.writer(fh, lineterminator="\n")
            w.writerow(["utc", "phase", "container", "cpu_percent", "memory_mib"])
            for line in stream.stdout:
                if not phase_file.exists():
                    break
                m, now = re.search(r"\{.*\}", line), time.time()
                if not m:
                    continue
                s = json.loads(m.group(0))
                mem = re.match(r"([\d.]+)([KMG]?i?B)", s["MemUsage"])
                if (
                    s["Name"] not in last
                    or not mem
                    or "--" in s["CPUPerc"]
                    or now - last[s["Name"]] < 0.95
                ):
                    continue
                last[s["Name"]] = now
                w.writerow(
                    [
                        datetime.fromtimestamp(now, timezone.utc).isoformat(
                            timespec="milliseconds"
                        ),
                        phase_file.read_text().strip(),
                        s["Name"],
                        s["CPUPerc"].rstrip("%"),
                        f"{float(mem.group(1)) * UNIT[mem.group(2)]:.1f}",
                    ]
                )
                fh.flush()
    finally:
        stream.terminate()
        try:
            stream.wait(timeout=5)
        except subprocess.TimeoutExpired:
            stream.kill()
            stream.wait()


if __name__ == "__main__":
    main()
