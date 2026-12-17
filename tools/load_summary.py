#!/usr/bin/env python3
"""Figures for load-test steps written by tools/run_load.sh. Host, standard library only.
    python3 tools/load_summary.py evidence/load/spark_26_<UTC>            one step
    python3 tools/load_summary.py --table evidence/load                   every step, as a Markdown table
    python3 tools/load_summary.py --brief evidence/load                   the brief's five columns, as a Markdown table
Rows a second count every line of the files: data rows, header lines and canaries. p95 is nearest-rank.
"""
import csv, glob, math, re, sys
from statistics import median

p95 = lambda v: sorted(v)[math.ceil(0.95 * len(v)) - 1]
three = lambda v: f"{median(v):.2f} / {p95(v):.2f} / {max(v):.2f}" if v else "none"


def step(base):
    text = open(base + ".txt").read()
    num = lambda k: float(re.search(rf"^{k}=([\d.]+)", text, re.M).group(1))
    start, end = num("feed_start"), num("feed_end")
    files = [(int(r["lines"]), float(r["landed_epoch"]), float(r["ingested_epoch"])) for r in csv.DictReader(open(base + ".files.csv"))]
    canary = [float(r["raw_latency_s"]) for r in csv.DictReader(open(base + ".canaries.csv"))]
    stats = [r for r in csv.DictReader(open(base + ".stats.csv")) if r["phase"] == "load"]
    use = {}
    for key, part in (("job", "spark"), ("db", "analytics")):
        rows = [r for r in stats if part in r["container"]]
        for c in ("cpu_percent", "memory_mib"):
            v = [float(r[c]) for r in rows]
            use[key, c] = (median(v), max(v))
    job = open(base + ".job.log").read()
    batches = [(float(s), int(n)) for n, s in re.findall(r"^batch \d+: lines=(\d+) .*? seconds=([\d.]+)", job, re.M)]
    later = batches[1:] or batches
    wrote = re.search(r"([\d,]+) file\(s\), ([\d,]+) row", open(base + ".feed.txt").read())
    result = re.findall(r"^RESULT: (.*)", text, re.M)
    m = re.search(r"engine=(\w+) asked=(\d+)", text)
    lost = re.search(r"not visible after (\d+) s", open(base + ".probe.txt").read())
    return {"timed out": f"canary {len(canary) + 1} not visible after {lost[1]} s, canaries {len(canary) + 2} to 10 not sent" if lost else "",
            "lower bound": float(lost[1]) if lost else None,"engine": m[1], "asked": int(m[2]),
            "generator rows/s": f"{int(wrote[2].replace(',', '')) / (end - start):.0f}",
            "landed rows/s": f"{sum(n for n, l, i in files if start <= l <= end) / (end - start):.0f}",
            "ingested rows/s": f"{sum(n for n, l, i in files if start <= i <= end) / (end - start):.0f}",
            "canary p50/p95/max s": three(canary), "canaries": str(len(canary)),
            "every file p50/p95/max s": three([i - l for n, l, i in files]),
            "files waiting at feed end": f"{num('files_landed_at_feed_end') - num('files_ingested_at_feed_end'):.0f} of {num('files_landed_at_feed_end'):.0f}",
            "drain s": f"{num('drained_at') - end:.1f}",
            "longest batch s (first / later)": f"{batches[0][0]:.2f} / {max(later)[0]:.2f} ({max(later)[1]} rows)",
            "job CPU % median/max": "{:.0f} / {:.0f}".format(*use["job", "cpu_percent"]),
            "job memory MiB median/max": "{:.0f} / {:.0f}".format(*use["job", "memory_mib"]),
            "DB CPU % median/max": "{:.0f} / {:.0f}".format(*use["db", "cpu_percent"]),
            "DB memory MiB median/max": "{:.0f} / {:.0f}".format(*use["db", "memory_mib"]),
            "reconcile": result[-1] if result else "NOT RUN"}


def brief(r):
    """Asked-for rate, achieved landed and ingested rates, latency, backlog at stop."""
    worst = r["canary p50/p95/max s"].split(" / ")
    latency = f"p50 {worst[0]} s, max {worst[2]} s"
    if r["lower bound"]:
        latency = f"at least {r['lower bound']:.0f} s ({r['timed out']}; measured {r['canaries']}: max {worst[2]} s)"
    return {"engine": r["engine"], "asked-for rows/s": r["asked"], "achieved landed rows/s": r["landed rows/s"],
            "achieved ingested rows/s": r["ingested rows/s"], "latency, 10 canaries": latency,
            "backlog at feed stop, files": r["files waiting at feed end"], "drain s": r["drain s"]}


if sys.argv[1] in ("--table", "--brief"):
    rows = []
    for f in glob.glob(sys.argv[2] + "/*.files.csv"):
        rows.append(step(f[:-len(".files.csv")]))
    rows.sort(key=lambda r: (r["engine"] != "spark", r["asked"]))
    rows = [brief(r) if sys.argv[1] == "--brief" else {k: v for k, v in r.items() if k not in ("timed out", "lower bound")} for r in rows]
    print("| " + " | ".join(rows[0]) + " |\n|" + "---|" * len(rows[0]))
    for r in rows:
        print("| " + " | ".join(str(v) for v in r.values()) + " |")
else:
    print("== figures")
    for k, v in step(sys.argv[1]).items():
        if k in ("timed out", "lower bound"): continue
        print(f"  {k:34s} {v}")
