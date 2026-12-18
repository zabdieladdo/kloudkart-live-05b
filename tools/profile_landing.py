#!/usr/bin/env python3
"""Read-only profile of the landed event files. Standard library only.

Usage:  python3 -I tools/profile_landing.py ./landing > evidence/findings/profile_<UTC>.txt

Assumes only the 12 documented columns. It never modifies, moves or deletes a file.
Every section prints counts so the numbers can be reconciled top to bottom.
"""

import csv
import io
import re
import statistics as st
import sys
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

COLS = [
    "event_id",
    "event_time",
    "session_id",
    "customer_id",
    "product_id",
    "category",
    "event_type",
    "quantity",
    "unit_price",
    "currency",
    "device",
    "city",
]
NAME = re.compile(r"^events_(\d+)_(\d{8}T\d{6})\.csv$")


def shape(v):
    """digits -> 9, letters -> a/A: reveals format variants without assuming any."""
    s = re.sub(r"[0-9]", "9", v)
    s = re.sub(r"[a-z]", "a", s)
    s = re.sub(r"[A-Z]", "A", s)
    return s


def parse_time(v):
    for f in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S%z", "%d/%m/%Y %H:%M"):
        try:
            d = datetime.strptime(v, f)
            return d.replace(tzinfo=None)
        except ValueError:
            pass
    if v.isdigit() and len(v) in (10, 13):
        n = int(v) / (1000 if len(v) == 13 else 1)
        return datetime.fromtimestamp(n, timezone.utc).replace(tzinfo=None)
    return None


def h(title):
    print(f"\n=== {title} ===")


def top(counter, n=12):
    for k, c in counter.most_common(n):
        print(f"  {c:7d}  {k!r}")
    if len(counter) > n:
        print(f"  ... {len(counter) - n} more distinct values")


def main(folder):
    files = sorted(p for p in Path(folder).iterdir() if p.is_file())
    h("0. Folder inventory")
    ok, odd = [], []
    for p in files:
        (ok if NAME.match(p.name) else odd).append(p)
    print(f"files matching events_<seq>_<time>.csv : {len(ok)}")
    print(f"other files (names): {[p.name for p in odd]}")

    seqs = [int(NAME.match(p.name).group(1)) for p in ok]
    h("1. Sequence numbers")
    print(
        f"first={min(seqs)} last={max(seqs)} count={len(seqs)} distinct={len(set(seqs))}"
    )
    missing = sorted(set(range(min(seqs), max(seqs) + 1)) - set(seqs))
    print(f"gaps inside the range: {missing}")
    print(
        f"duplicate sequence numbers: {[s for s, c in Counter(seqs).items() if c > 1]}"
    )

    rows = []  # (file, line_no, fields)
    headers = Counter()
    nohdr, enc_bad, bom, crlf, empty = [], [], [], [], []
    lines_total = hdr_lines = 0
    for p in ok:
        raw = p.read_bytes()
        if raw.startswith(b"\xef\xbb\xbf"):
            bom.append(p.name)
        if b"\r\n" in raw:
            crlf.append(p.name)
        if not raw.strip():
            empty.append(p.name)
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError:
            enc_bad.append(p.name)
            text = raw.decode("utf-8", errors="replace")
        lines_total += len(text.splitlines())
        rdr = list(csv.reader(io.StringIO(text)))
        if rdr and rdr[0] and rdr[0][0] == "event_id":
            headers[tuple(rdr[0])] += 1
            hdr_lines += 1
            rdr = rdr[1:]
        else:
            nohdr.append(p.name)
        for i, f in enumerate(rdr, 1):
            rows.append((p.name, i, f))

    h("2. File-level checks")
    print(f"total lines in all files        : {lines_total}")
    print(f"header lines                    : {hdr_lines}")
    print(f"data lines (lines - headers)    : {lines_total - hdr_lines}")
    print(
        f"data rows parsed by csv module  : {len(rows)}   (differs from data lines => quoted newlines)"
    )
    print(f"files WITHOUT a header line     : {len(nohdr)} {nohdr}")
    print("distinct header lines:")
    for hd, c in headers.items():
        print(
            f"  {c:5d} files  {len(hd)} cols  {list(hd) if list(hd) != COLS else 'documented 12 columns'}"
        )
    print(f"files with BOM={bom} CRLF={len(crlf)} non-UTF8={enc_bad} empty={empty}")

    h("3. Fields per row (documented = 12)")
    fc = Counter(len(f) for _, _, f in rows)
    top(fc)
    short = [(n, i, f) for n, i, f in rows if len(f) < 12]
    print(f"rows with fewer than 12 fields: {len(short)}; first 3:")
    for n, i, f in short[:3]:
        print(f"  {n} line {i}: {f}")
    wide = [(n, i, f) for n, i, f in rows if len(f) > 12]
    print(
        f"rows with more than 12 fields: {len(wide)}; files involved: {sorted({n for n, _, _ in wide})[:8]}"
    )

    full = [(n, i, f + [""] * (12 - len(f))) for n, i, f in rows if len(f) >= 12]
    # only rows with >=12 fields are profiled column-wise; shorter ones are counted above
    col = {c: [f[k] for _, _, f in full] for k, c in enumerate(COLS)}

    h("4. Blank values per column (rows with >=12 fields)")
    for c in COLS:
        print(f"  {c:12s} blank={sum(1 for v in col[c] if v.strip() == ''):6d}")

    h("5. Categorical columns: distinct values")
    for c in ("category", "event_type", "currency", "device", "city"):
        print(f"-- {c}: {len(set(col[c]))} distinct")
        top(Counter(col[c]), 15)

    h("6. Shapes (digits=9, lower=a, upper=A): format variants")
    for c in ("event_id", "event_time", "product_id", "quantity", "unit_price"):
        print(f"-- {c}")
        top(Counter(shape(v) for v in col[c]), 10)

    h("7. event_id: identity and duplicates")
    ids = col["event_id"]
    cnt = Counter(ids)
    dup_ids = {k for k, c in cnt.items() if c > 1}
    print(
        f"rows={len(ids)} distinct event_id={len(cnt)} repeated ids={len(dup_ids)} extra rows={len(ids) - len(cnt)}"
    )
    by_id = defaultdict(list)
    for n, i, f in full:
        by_id[f[0]].append((n, f))
    same_content = diff_content = same_file = cross_file = 0
    samples = []
    for k in sorted(dup_ids):
        occ = by_id[k]
        contents = {tuple(f) for _, f in occ}
        files_ = {n for n, _ in occ}
        same_content += len(contents) == 1
        diff_content += len(contents) > 1
        same_file += len(files_) == 1
        cross_file += len(files_) > 1
        if len(samples) < 3 and len(contents) > 1:
            samples.append((k, occ))
    print(
        f"repeated ids with identical content: {same_content}; with different content: {diff_content}"
    )
    print(f"repeated ids inside one file: {same_file}; across files: {cross_file}")
    for k, occ in samples:
        print(f"  differing example {k}:")
        for n, f in occ:
            print(f"    {n}: {f}")
    h("8. Same content under different event_id")
    pairs = defaultdict(set)
    for n, i, f in full:
        pairs[tuple(f[1:12])].add(f[0])
    rekeyed = {k: v for k, v in pairs.items() if len(v) > 1}
    print(f"content groups (cols 2-12) carrying more than one event_id: {len(rekeyed)}")
    for k, v in list(rekeyed.items())[:3]:
        print(f"  ids={sorted(v)} content={k[:4]}...")

    h("9. event_time: arrival delay vs the file's own wall-clock name")
    delays, bad_time, future = [], [], 0
    fname_ts = {
        p.name: datetime.strptime(NAME.match(p.name).group(2), "%Y%m%dT%H%M%S")
        for p in ok
    }
    for n, i, f in full:
        t = parse_time(f[1])
        if t is None:
            bad_time.append((n, f[1]))
            continue
        d = (fname_ts[n] - t).total_seconds()
        delays.append(d)
        if d < 0:
            future += 1
    print(
        f"unparsable event_time: {len(bad_time)}; examples: {sorted({v for _, v in bad_time})[:6]}"
    )
    if delays:
        ds = sorted(delays)

        def delay_quantile(p):
            return ds[min(len(ds) - 1, int(p * len(ds)))]

        print(
            f"parsed={len(ds)}  delay seconds (file name time minus event_time; assumes same clock/zone)"
        )
        print(
            f"  min={ds[0]:.0f} p50={delay_quantile(0.5):.0f} p90={delay_quantile(0.9):.0f} p95={delay_quantile(0.95):.0f} p99={delay_quantile(0.99):.0f} max={ds[-1]:.0f}"
        )
        print(f"  negative (event after the file was written): {future}")
        for th in (30, 60, 120, 300, 600, 1800, 3600, 7200):
            print(f"  later than {th:5d}s: {sum(1 for d in ds if d > th):6d}")

    h("10. Numbers")

    def read_metric(v):
        try:
            return float(v)
        except ValueError:
            return None

    q_bad = Counter(
        v
        for v in col["quantity"]
        if read_metric(v) is None
        or read_metric(v) != int(read_metric(v))
        or read_metric(v) <= 0
    )
    print(f"quantity not a positive whole number: {sum(q_bad.values())}")
    top(q_bad, 8)
    p_bad = Counter(
        v for v in col["unit_price"] if read_metric(v) is None or read_metric(v) <= 0
    )
    print(f"unit_price not a positive number: {sum(p_bad.values())}")
    top(p_bad, 8)
    by_prod = defaultdict(list)
    for n, i, f in full:
        x = read_metric(f[8])
        if x and x > 0:
            by_prod[(f[4], f[9])].append(x)
    print("per (product_id, currency): count / min / median / max   (first 40 keys)")
    for k in sorted(by_prod)[:40]:
        v = by_prod[k]
        print(f"  {k}: {len(v)} / {min(v):.2f} / {st.median(v):.2f} / {max(v):.2f}")

    h("11. Rows per file")
    pf = Counter(n for n, _, _ in rows)
    v = sorted(pf.values())
    print(
        f"files={len(pf)} rows min={v[0]} median={st.median(v)} max={v[-1]} total={sum(v)}"
    )
    print(
        "\nRECONCILIATION: lines - header lines = data lines = rows parsed ="
        f" {lines_total - hdr_lines} = {len(rows)}"
    )


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "./landing")
