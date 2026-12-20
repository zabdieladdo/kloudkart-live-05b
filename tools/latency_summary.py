#!/usr/bin/env python3
"""Summarises one latency run from its raw files. Host, standard library only.

Usage:  python3 tools/latency_summary.py evidence/latency <UTC stamp of the run>
p95 is nearest-rank, so with fewer than 20 runs it equals the maximum.
"""

import argparse
import csv
import math
import re
from datetime import datetime, timezone
from pathlib import Path
from statistics import median


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder")
    parser.add_argument("timestamp")
    args = parser.parse_args()
    folder, ts = args.folder, args.timestamp

    def read_csv(name):
        with open(f"{folder}/{name}_{ts}.csv", newline="") as source:
            return list(csv.DictReader(source))

    canaries, stats, batch_of = (
        read_csv("canaries"),
        read_csv("stats"),
        {r["source_file"]: int(r["batch_id"]) for r in read_csv("batches")},
    )
    log = Path(f"{folder}/job_{ts}.log").read_text()

    def p95(v):
        return sorted(v)[math.ceil(0.95 * len(v)) - 1]

    cases = list(dict.fromkeys(r["case"] for r in canaries))

    print("== Landed to queryable, seconds")
    print(
        f"  {'case':14s} {'rows':>4s} {'runs':>4s}   {'raw p50':>8s} {'p95':>6s} {'max':>6s}   {'board p50':>9s} {'p95':>6s} {'max':>6s}"
    )

    def line(name, sel):
        a, b = (
            [float(r[c]) for r in sel] for c in ("raw_latency_s", "board_latency_s")
        )
        rows = "/".join(sorted({r["rows"] for r in sel}, key=int))
        print(
            f"  {name:14s} {rows:>6s} {len(sel):2d}   {median(a):8.2f} {p95(a):6.2f} {max(a):6.2f}   {median(b):9.2f} {p95(b):6.2f} {max(b):6.2f}"
        )

    for c in cases:
        line(c, [r for r in canaries if r["case"] == c])
    line("all warm idle", [r for r in canaries if r["case"].startswith("warm")])
    line("all not cold", [r for r in canaries if r["case"] != "cold"])

    print("== CPU (100% = one core) and memory (MiB), about one sample a second")
    for c in cases:
        for name in sorted({s["container"] for s in stats}):
            v = [
                (float(s["cpu_percent"]), float(s["memory_mib"]))
                for s in stats
                if s["phase"] == c and s["container"] == name
            ]
            if v:
                cpu, mem = zip(*v)
                print(
                    f"  {c:14s} {name:28s} samples={len(v):3d}  cpu median={median(cpu):6.1f} max={max(cpu):6.1f}   memory median={median(mem):7.1f} max={max(mem):7.1f}"
                )

    # Where the time went, from the job's own log. trigger: Spark's progress; batch: the job's batch line.
    trig = {
        int(m[1]): datetime.fromisoformat(m[2].replace("Z", "+00:00")).timestamp()
        for m in re.finditer(r"^trigger (\d+): at=(\S+)", log, re.MULTILINE)
    }
    batch = {
        int(m[1]): m
        for m in re.finditer(
            r"^batch (\d+): lines=(\d+) .*?began=(\S+) parse_and_stage=(\S+) route_and_store=(\S+) commit=(\S+)",
            log,
            re.MULTILINE,
        )
    }
    print("== Breakdown per canary, seconds (they add up to the raw latency)")
    print(
        f"  {'case':14s} run batch lines {'wait':>6s} {'start':>6s} {'stage':>6s} {'route':>6s} {'commit':>6s} {'seen':>6s} = {'raw':>6s}"
    )
    parts = {}
    for r in canaries:
        n = batch_of[r["file"]]
        if n not in trig or n not in batch:
            print(f"  {r['case']:14s} {r['run']:>3s} {n:5d} not in the job log")
            continue
        m, landed, seen = (
            batch[n],
            float(r["landed_epoch"]),
            float(r["raw_visible_epoch"]),
        )
        day = datetime.fromtimestamp(trig[n], timezone.utc).date()
        began = datetime.combine(
            day, datetime.strptime(m[3], "%H:%M:%S.%f").time(), timezone.utc
        ).timestamp()
        stage, route, commit = float(m[4]), float(m[5]), float(m[6])
        p = [
            trig[n] - landed,
            began - trig[n],
            stage,
            route,
            commit,
            seen - (began + stage + route + commit),
        ]
        parts.setdefault(r["case"], []).append(p)
        print(
            f"  {r['case']:14s} {r['run']:>3s} {n:5d} {m[2]:>5s} "
            + " ".join(f"{x:6.3f}" for x in p)
            + f" = {seen - landed:6.3f}"
        )
    for c, v in parts.items():
        print(
            f"  {c:14s} median          "
            + " ".join(f"{median(x):6.3f}" for x in zip(*v))
        )


if __name__ == "__main__":
    main()
