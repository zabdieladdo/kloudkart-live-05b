#!/usr/bin/env python3
"""Figures for load-test steps written by tools/run_load.sh. Host, standard library only.
    python3 tools/load_summary.py evidence/load/spark_26_<UTC>            one step
    python3 tools/load_summary.py --table evidence/load                   every step, as a Markdown table
    python3 tools/load_summary.py --brief evidence/load                   the brief's five columns, as a Markdown table
Rows a second count every line of the files: data rows, header lines and canaries. p95 is nearest-rank.
"""

import argparse
import csv
import glob
import math
import re
from pathlib import Path
from statistics import median


def p95(v):
    return sorted(v)[math.ceil(0.95 * len(v)) - 1]


def latency_summary(v):
    return f"{median(v):.2f} / {p95(v):.2f} / {max(v):.2f}" if v else "none"


def read_csv(path):
    with open(path, newline="") as source:
        return list(csv.DictReader(source))


def step(base):
    text = Path(base + ".txt").read_text()

    def read_metric(k):
        return float(re.search(rf"^{k}=([\d.]+)", text, re.MULTILINE).group(1))

    start, end = read_metric("feed_start"), read_metric("feed_end")
    files = [
        (int(r["lines"]), float(r["landed_epoch"]), float(r["ingested_epoch"]))
        for r in read_csv(base + ".files.csv")
    ]
    canary = [float(r["raw_latency_s"]) for r in read_csv(base + ".canaries.csv")]
    stats = [r for r in read_csv(base + ".stats.csv") if r["phase"] == "load"]
    use = {}
    for key, part in (("job", "spark"), ("db", "analytics")):
        rows = [r for r in stats if part in r["container"]]
        for c in ("cpu_percent", "memory_mib"):
            v = [float(r[c]) for r in rows]
            use[key, c] = (median(v), max(v))
    job = Path(base + ".job.log").read_text()
    batches = [
        (float(s), int(n))
        for n, s in re.findall(
            r"^batch \d+: lines=(\d+) .*? seconds=([\d.]+)", job, re.MULTILINE
        )
    ]
    later = batches[1:] or batches
    wrote = re.search(
        r"([\d,]+) file\(s\), ([\d,]+) row", Path(base + ".feed.txt").read_text()
    )
    result = re.findall(r"^RESULT: (.*)", text, re.MULTILINE)
    m = re.search(r"engine=(\w+) asked=(\d+)", text)
    lost = re.search(
        r"not visible after (\d+) s", Path(base + ".probe.txt").read_text()
    )
    return {
        "timed out": f"canary {len(canary) + 1} not visible after {lost[1]} s, canaries {len(canary) + 2} to 10 not sent"
        if lost
        else "",
        "lower bound": float(lost[1]) if lost else None,
        "engine": m[1],
        "asked": int(m[2]),
        "generator rows/s": f"{int(wrote[2].replace(',', '')) / (end - start):.0f}",
        "landed rows/s": f"{sum(n for n, l, i in files if start <= l <= end) / (end - start):.0f}",
        "ingested rows/s": f"{sum(n for n, l, i in files if start <= i <= end) / (end - start):.0f}",
        "canary p50/p95/max s": latency_summary(canary),
        "canaries": str(len(canary)),
        "every file p50/p95/max s": latency_summary([i - l for n, l, i in files]),
        "files waiting at feed end": f"{read_metric('files_landed_at_feed_end') - read_metric('files_ingested_at_feed_end'):.0f} of {read_metric('files_landed_at_feed_end'):.0f}",
        "drain s": f"{read_metric('drained_at') - end:.1f}",
        "longest batch s (first / later)": f"{batches[0][0]:.2f} / {max(later)[0]:.2f} ({max(later)[1]} rows)",
        "job CPU % median/max": "{:.0f} / {:.0f}".format(*use["job", "cpu_percent"]),
        "job memory MiB median/max": "{:.0f} / {:.0f}".format(
            *use["job", "memory_mib"]
        ),
        "DB CPU % median/max": "{:.0f} / {:.0f}".format(*use["db", "cpu_percent"]),
        "DB memory MiB median/max": "{:.0f} / {:.0f}".format(*use["db", "memory_mib"]),
        "reconcile": result[-1] if result else "NOT RUN",
    }


def brief(r):
    """Asked-for rate, achieved landed and ingested rates, latency, backlog at stop."""
    worst = r["canary p50/p95/max s"].split(" / ")
    latency = f"p50 {worst[0]} s, max {worst[2]} s"
    if r["lower bound"]:
        latency = f"at least {r['lower bound']:.0f} s ({r['timed out']}; measured {r['canaries']}: max {worst[2]} s)"
    return {
        "engine": r["engine"],
        "asked-for rows/s": r["asked"],
        "achieved landed rows/s": r["landed rows/s"],
        "achieved ingested rows/s": r["ingested rows/s"],
        "latency, 10 canaries": latency,
        "backlog at feed stop, files": r["files waiting at feed end"],
        "drain s": r["drain s"],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    formats = parser.add_mutually_exclusive_group()
    formats.add_argument("--table", action="store_true")
    formats.add_argument("--brief", action="store_true")
    parser.add_argument("path")
    args = parser.parse_args()
    if args.table or args.brief:
        rows = []
        for f in glob.glob(args.path + "/*.files.csv"):
            rows.append(step(f[: -len(".files.csv")]))
        if not rows:
            parser.error("No step files found")
        rows.sort(key=lambda r: (r["engine"] != "spark", r["asked"]))
        rows = [
            brief(r)
            if args.brief
            else {k: v for k, v in r.items() if k not in ("timed out", "lower bound")}
            for r in rows
        ]
        print("| " + " | ".join(rows[0]) + " |\n|" + "---|" * len(rows[0]))
        for r in rows:
            print("| " + " | ".join(str(v) for v in r.values()) + " |")
    else:
        print("== figures")
        for k, v in step(args.path).items():
            if k in ("timed out", "lower bound"):
                continue
            print(f"  {k:34s} {v}")


if __name__ == "__main__":
    main()
