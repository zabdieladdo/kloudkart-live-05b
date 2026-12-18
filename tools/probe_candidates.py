#!/usr/bin/env python3
"""Read-only evidence for the candidate findings. Standard library only.

Usage:  python3 -I tools/probe_candidates.py ./landing > evidence/findings/probe_<UTC>.txt

Opens the landed files for reading only. Unless a section says otherwise it uses rows with
exactly 12 fields, the base used by profile_landing.py. "line" is the physical line in the
file, counting the header as line 1. No section says why a value is the way it is.
"""

import csv
import re
import sys
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from itertools import pairwise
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
ISO = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(Z|[+-]\d{2}:?\d{2})$")
DMY = re.compile(r"^(\d{2})/(\d{2})/(\d{4}) \d{2}:\d{2}$")
EPOCH = re.compile(r"^(\d{10}|\d{13})$")
TYPES = {
    "view": "view",
    "product_view": "view",
    "page_view": "view",
    "add_to_cart": "add_to_cart",
    "cart_add": "add_to_cart",
    "addtocart": "add_to_cart",
    "purchase": "purchase",
    "checkout": "checkout",
}
ORDER = ["view", "add_to_cart", "checkout", "purchase"]
BUCKETS = [(30, 60), (60, 300), (300, 600), (600, 1800), (1800, 7200), (7200, None)]


class Row:
    def __init__(self, file, seq, line, f):
        self.file, self.seq, self.line, self.f = file, seq, line, f
        for c, v in zip(COLS, f):
            setattr(self, c, v)
        if len(f) >= 12:
            self.kind = TYPES.get(
                self.event_type.strip().lower(), "UNMAPPED:" + self.event_type
            )
            self.t = parse_time(self.event_time)

    def where(self):
        return f"{self.file} line {self.line}"


def parse_time(v):
    """Naive UTC. An offset, when present, is converted; other formats are read as UTC."""
    try:
        if ISO.match(v):
            return (
                datetime.strptime(v, "%Y-%m-%dT%H:%M:%S%z")
                .astimezone(timezone.utc)
                .replace(tzinfo=None)
            )
        if EPOCH.match(v):
            return datetime(1970, 1, 1) + timedelta(
                seconds=int(v) / (1000 if len(v) == 13 else 1)
            )
        return datetime.strptime(
            v, "%d/%m/%Y %H:%M" if DMY.match(v) else "%Y-%m-%d %H:%M:%S"
        )
    except ValueError:
        return None


def dec(v):
    try:
        d = Decimal(v)
        return d if d.is_finite() else None
    except InvalidOperation:
        return None


def h(t):
    print(f"\n=== {t} ===")


def kinds(counter):
    return ", ".join(
        f"{k}={counter[k]}" for k in ORDER + sorted(set(counter) - set(ORDER))
    )


def load(folder):
    rows, first, stamps = [], {}, {}
    for p in sorted(Path(folder).iterdir()):
        m = NAME.match(p.name)
        if not m:
            continue
        stamps[p.name] = datetime.strptime(m.group(2), "%Y%m%dT%H%M%S")
        with p.open(encoding="utf-8", newline="") as fh:
            rdr = csv.reader(fh)
            for n, f in enumerate(rdr):
                if n == 0:
                    first[p.name] = f
                    if f and f[0] == "event_id":
                        continue
                rows.append(Row(p.name, int(m.group(1)), rdr.line_num, f))
    return rows, first, stamps


def main(folder):
    allrows, first, stamps = load(folder)
    full = [r for r in allrows if len(r.f) == 12]
    h("0. Base")
    print(
        f"files={len(first)} rows={len(allrows)} rows with 12 fields={len(full)} other={len(allrows) - len(full)}"
    )
    print(f"event_type after mapping: {kinds(Counter(r.kind for r in full))}")

    h("1. Repeated event_id, and identical content under different event_id")
    by_id = defaultdict(list)
    for r in full:
        by_id[r.event_id].append(r)
    reps = {k: v for k, v in by_id.items() if len(v) > 1}
    diff = {k: v for k, v in reps.items() if len({tuple(r.f) for r in v}) > 1}
    same = {k: v for k, v in reps.items() if k not in diff}
    print(
        f"repeated ids={len(reps)} different content={len(diff)} identical content={len(same)}"
    )
    print(
        f"occurrences per repeated id: {dict(Counter(len(v) for v in reps.values()))}"
    )
    print("-- 1a. ids with different content")
    colc, tc = Counter(), Counter()
    for k, v in sorted(diff.items()):
        cols = [c for i, c in enumerate(COLS) if len({r.f[i] for r in v}) > 1]
        colc.update(cols)
        tc[tuple(r.kind for r in v)] += 1
        print(f"  {k}: occurrences={len(v)} differing columns={cols}")
        for r in v:
            print(f"    {r.where()}: {r.f}")
    print(f"  columns differing, count of ids: {dict(colc)}")
    print(f"  mapped event types in arrival order, count of ids: {dict(tc)}")
    print("-- 1b. ids with identical content")
    infile = {k: v for k, v in same.items() if len({r.file for r in v}) == 1}
    print(
        f"  all occurrences in one file={len(infile)}; across files={len(same) - len(infile)}"
    )
    print(
        f"  extra rows={sum(len(v) - 1 for v in same.values())}; "
        f"ids by mapped event type: {kinds(Counter(v[0].kind for v in same.values()))}"
    )
    print(
        f"  repeats on adjacent lines={sum(all(b.line - a.line == 1 for a, b in pairwise(v)) for v in infile.values())}"
    )
    for n, c in sorted(Counter(v[0].file for v in infile.values()).items()):
        print(f"    {c:3d} ids  {n}")
    for k, v in list(same.items())[:3]:
        print(f"  example {k}: lines {[(r.file, r.line) for r in v]} {v[0].f}")
    print("-- 1c. identical columns 2-12 under different event_id")
    groups = defaultdict(list)
    for r in full:
        groups[tuple(r.f[1:])].append(r)
    groups = {k: v for k, v in groups.items() if len({r.event_id for r in v}) > 1}
    gids = {r.event_id for v in groups.values() for r in v}
    print(
        f"  groups={len(groups)} distinct ids in them={len(gids)} rows in them={sum(map(len, groups.values()))}"
    )
    print(
        f"  groups with an id in the {len(diff)} different-content ids: "
        f"{sum(any(r.event_id in diff for r in v) for v in groups.values())}; ids shared: {sorted(gids & set(diff))}"
    )
    print(
        f"  groups with an id in the {len(same)} identical-content ids: "
        f"{sum(any(r.event_id in same for r in v) for v in groups.values())}; ids shared: {sorted(gids & set(same))}"
    )
    print(
        f"  groups in one file={sum(len({r.file for r in v}) == 1 for v in groups.values())}; "
        f"by mapped event type: {kinds(Counter(v[0].kind for v in groups.values()))}"
    )
    print(
        f"  (first file, last file), count of groups: "
        f"{dict(Counter((min(r.seq for r in v), max(r.seq for r in v)) for v in groups.values()))}"
    )
    for k, v in groups.items():
        print(f"    {[(r.event_id, r.file, r.line) for r in v]} {list(k)}")

    h("2. checkout vs purchase per session_id")
    sess = defaultdict(list)
    for r in full:
        if r.session_id.strip():
            sess[r.session_id].append(r)
    blank = [r for r in full if not r.session_id.strip()]
    print(
        f"distinct non-blank session_id={len(sess)}; rows with blank session_id, excluded={len(blank)} "
        f"({kinds(Counter(r.kind for r in blank))})"
    )
    has = Counter()
    for v in sess.values():
        ks = {r.kind for r in v}
        has[("checkout" in ks, "purchase" in ks)] += 1
    print(
        f"sessions: both={has[True, True]} only checkout={has[True, False]} "
        f"only purchase={has[False, True]} neither={has[False, False]}"
    )
    co = {k: v for k, v in sess.items() if any(r.kind == "checkout" for r in v)}
    seqs = Counter()
    print(
        "sessions with a checkout, rows sorted by event_time (file and line break ties; '?' = unparsable time, last):"
    )
    for k, v in sorted(co.items()):
        v = sorted(v, key=lambda r: (r.t is None, r.t or datetime.min, r.seq, r.line))
        seqs[" > ".join(r.kind for r in v)] += 1
        print(f"  {k}: rows={len(v)} distinct ids={len({r.event_id for r in v})}")
        for r in v:
            print(
                f"    {r.t or '?'} raw_time={r.event_time!r} type={r.event_type!r} product={r.product_id!r} "
                f"qty={r.quantity!r} price={r.unit_price!r} {r.currency} id={r.event_id} {r.where()}"
            )
    print("order patterns, count of sessions:")
    for s, c in seqs.most_common():
        print(f"  {c:3d}  {s}")

    h("3. GHp rows against GHS prices for the same product_id")
    ref = defaultdict(set)
    for r in full:
        d = dec(r.unit_price)
        if r.currency == "GHS" and r.product_id.strip() and d is not None and d > 0:
            ref[r.product_id].add(d)
    print(
        f"products with a GHS reference={len(ref)}; with more than one distinct GHS price="
        f"{sum(len(s) > 1 for s in ref.values())}"
    )
    res, ex = Counter(), defaultdict(list)
    ghp = [r for r in full if r.currency == "GHp"]
    for r in ghp:
        d = dec(r.unit_price)
        key = (
            "unit_price not numeric"
            if d is None
            else "no reference price"
            if r.product_id not in ref
            else "match"
            if d / 100 in ref[r.product_id]
            else "no match"
        )
        res[key] += 1
        ex[key].append(r)
    print(
        f"GHp rows={len(ghp)}: "
        + ", ".join(
            f"{k}={res[k]}"
            for k in (
                "match",
                "no match",
                "no reference price",
                "unit_price not numeric",
            )
        )
    )
    print(f"GHp rows by mapped event type: {kinds(Counter(r.kind for r in ghp))}")
    for k, v in ex.items():
        print(f"  {k}, examples:")
        for r in v[: 3 if k == "match" else None]:
            print(
                f"    {r.where()} product={r.product_id!r} GHp={r.unit_price} "
                f"GHS seen={[str(x) for x in sorted(ref.get(r.product_id, []))]}"
            )

    h("4. quantity <= 0 by mapped event type")
    bad = [r for r in full if dec(r.quantity) is not None and dec(r.quantity) <= 0]
    print(
        f"quantity not numeric={sum(dec(r.quantity) is None for r in full)}; quantity <= 0: {len(bad)}"
    )
    for k in ORDER:
        c = Counter(r.quantity for r in bad if r.kind == k)
        print(
            f"  {k:12s} quantity<=0: {sum(c.values()):4d} of {sum(r.kind == k for r in full):5d} rows  by value {dict(c)}"
        )
    for r in bad[:5]:
        print(f"  example {r.where()}: {r.f}")

    h("5. Rows without 12 fields")
    for r in (r for r in allrows if len(r.f) != 12):
        with (Path(folder) / r.file).open(encoding="utf-8") as source:
            last = sum(1 for _ in source)
        print(f"  {r.where()} of {last}: fields={len(r.f)}")
        print(f"    present: {dict(zip(COLS, r.f))}")
        print(f"    event_id also on a 12-field row: {r.event_id in by_id}")

    h("6. event_time formats")
    un = [r for r in full if r.t is None]
    print(f"unparsable={len(un)}; by value: {dict(Counter(r.event_time for r in un))}")
    for r in un:
        print(f"  {r.event_time!r} {r.kind} {r.where()}")
    iso = [ISO.match(r.event_time).group(1) for r in full if ISO.match(r.event_time)]
    print(
        f"ISO values with an offset={len(iso)}; distinct offsets: {dict(Counter(iso))}"
    )
    dmy = [DMY.match(r.event_time) for r in full if DMY.match(r.event_time)]
    print(
        f"dd/mm/yyyy rows={len(dmy)}; first number <= 12={sum(int(m.group(1)) <= 12 for m in dmy)}; "
        f"distinct dates: {dict(Counter(m.group(0)[:10] for m in dmy))}"
    )
    ep = [r for r in full if EPOCH.match(r.event_time)]
    print(
        f"epoch rows={len(ep)} by digits: {dict(Counter(len(r.event_time) for r in ep))}"
    )
    if ep:
        lo, hi = min(ep, key=lambda r: r.t), max(ep, key=lambda r: r.t)
        print(
            f"  min={lo.event_time} ({lo.t} UTC) max={hi.event_time} ({hi.t} UTC) "
            f"outside 2026={sum(r.t.year != 2026 for r in ep)}"
        )

    h("7. customer_id blank vs filled inside a session")
    multi = {k: v for k, v in sess.items() if len(v) > 1}
    mix, examples, manyc = Counter(), [], 0
    for k, v in multi.items():
        b = sum(not r.customer_id.strip() for r in v)
        mix["all blank" if b == len(v) else "all filled" if b == 0 else "mixed"] += 1
        manyc += len({r.customer_id for r in v if r.customer_id.strip()}) > 1
        if 0 < b < len(v):
            examples.append((k, v))
    print(
        f"sessions={len(sess)} with one row={len(sess) - len(multi)} with more than one row={len(multi)}"
    )
    print(
        f"of those with more than one row: mixed={mix['mixed']} all blank={mix['all blank']} all filled={mix['all filled']}"
    )
    print(f"sessions with more than one distinct non-blank customer_id={manyc}")
    for k, v in examples[:3] or list(multi.items())[:3]:
        print(f"  example {k}: {[(r.customer_id, r.kind, r.file, r.line) for r in v]}")

    h("8. Delay (file name time minus event_time) by bucket and mapped event type")
    timed = [
        (r, (stamps[r.file] - r.t).total_seconds()) for r in full if r.t is not None
    ]
    print(
        f"rows with a parsed time={len(timed)}; delay <= 30 s={sum(d <= 30 for _, d in timed)}; "
        f"later than 30 s={sum(d > 30 for _, d in timed)}"
    )
    for lo, hi in BUCKETS:
        sel = [(r, d) for r, d in timed if d > lo and (hi is None or d <= hi)]
        print(
            f"  >{lo:5d} to {'max' if hi is None else '<=' + str(hi):>6s} s: {len(sel):4d}  "
            f"{kinds(Counter(r.kind for r, _ in sel))}  files={len({r.file for r, _ in sel})}"
        )
        fmt = Counter(
            "dd/mm (no seconds)" if DMY.match(r.event_time) else "other" for r, _ in sel
        )
        print(f"      by time format: {dict(fmt)}")
        for r, d in sel[:2]:
            print(
                f"      example delay={d:.0f} {r.event_time!r} {r.event_id} {r.where()}"
            )
    late = [(r, d) for r, d in timed if d > 7200]
    earlier = sum(any(o.seq < r.seq for o in by_id[r.event_id]) for r, _ in late)
    other = sum(any(o is not r for o in by_id[r.event_id]) for r, _ in late)
    print(
        f"rows over 7200 s={len(late)}: event_id in an earlier file={earlier}; event_id on any other row={other}; "
        f"columns 2-12 also under another event_id={sum(tuple(r.f[1:]) in groups for r, _ in late)}"
    )
    for r, d in late:
        print(f"    delay={d:.0f} {r.where()}: {r.f}")

    h("9. product_id")
    prod = defaultdict(Counter)
    for r in full:
        prod[r.product_id][r.category] += 1
    print(f"distinct values, blank included={len(prod)}")
    for k in sorted(prod, key=lambda x: (len(x), x)):
        print(
            f"  {k!r}: rows={sum(prod[k].values())} categories={dict(prod[k].most_common())}"
        )
    five = [r for r in full if re.fullmatch(r"\d{5}", r.product_id)]
    print(f"five-digit rows={len(five)} distinct={len({r.product_id for r in five})}")
    for r in five:
        print(f"    {r.where()}: {r.f}")

    h("10. Files without a header line")
    nh = [n for n, f in first.items() if not f or f[0] != "event_id"]
    print(
        f"count={len(nh)}; sequence numbers={[int(NAME.match(n).group(1)) for n in nh]}"
    )
    for n in nh:
        with (Path(folder) / n).open(encoding="utf-8", newline="") as fh:
            print(f"  {n} first line: {fh.readline()!r}")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "./landing")
