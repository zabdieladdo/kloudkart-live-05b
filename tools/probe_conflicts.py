#!/usr/bin/env python3
"""Read-only: conflicting event_ids, same-content groups, purchase exposure. Standard library only.

Usage:  python3 -I tools/probe_conflicts.py ./landing > evidence/findings/probe3c_<UTC>.txt

Reuses the loader and parsers in probe_candidates.py (same folder). Base: rows with exactly 12
fields. "line" is the physical line, header = line 1. "Seen first" = lowest file sequence, then line.

Mapped comparison of columns 2-12:
  event_type  mapped to view / add_to_cart / checkout / purchase
  category    trimmed, lower case, '&' read as 'and'
  event_time  parsed to UTC and compared to the second; to the minute if either side is dd/mm/yyyy,
              which carries no seconds; unparsable values must be equal as written
  others      compared as written (currency, price and city variants are NOT mapped)
"""

import sys
from collections import Counter, defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from probe_candidates import DMY, dec, h, kinds, load

FAMILY = ("purchase", "checkout")


def mapped_key(r):
    cat = " ".join(r.category.strip().lower().replace("&", "and").split())
    return (r.session_id, r.customer_id, r.product_id, cat, r.kind, *r.f[7:])


def same_time(a, b):
    if a.t is None or b.t is None:
        return a.event_time == b.event_time
    if DMY.match(a.event_time) or DMY.match(b.event_time):
        return a.t.replace(second=0, microsecond=0) == b.t.replace(
            second=0, microsecond=0
        )
    return a.t.replace(microsecond=0) == b.t.replace(microsecond=0)


def main(folder):
    allrows, first, stamps = load(folder)
    full = [r for r in allrows if len(r.f) == 12]
    by_id, raw, loose = defaultdict(list), defaultdict(list), defaultdict(list)
    for r in full:
        by_id[r.event_id].append(r)
        raw[tuple(r.f[1:])].append(r)
        loose[mapped_key(r)].append(r)
    conflict = {k: v for k, v in by_id.items() if len({tuple(r.f) for r in v}) > 1}
    repeat = {k: v for k, v in by_id.items() if len(v) > 1 and k not in conflict}
    groups = [v for v in raw.values() if len({r.event_id for r in v}) > 1]

    def raw_twins(r):
        return [o for o in raw[tuple(r.f[1:])] if o.event_id != r.event_id]

    def map_twins(r):
        return [
            o
            for o in loose[mapped_key(r)]
            if o.event_id != r.event_id and same_time(r, o)
        ]

    h("0. Base")
    print(
        f"rows with 12 fields={len(full)} conflicting ids={len(conflict)} identical repeats={len(repeat)} "
        f"same-content groups (raw)={len(groups)}"
    )

    def matching_id_pairs(fn):
        return {frozenset((r.event_id, o.event_id)) for r in full for o in fn(r)}

    pr, pm = matching_id_pairs(raw_twins), matching_id_pairs(map_twins)
    print(
        f"pairs of different ids with equal columns 2-12: raw={len(pr)} mapped={len(pm)} mapped only={len(pm - pr)}"
    )
    fmt = Counter()
    for p in pm - pr:
        a, b = [by_id[i] for i in sorted(p)]
        m = [
            (x, y)
            for x in a
            for y in b
            if mapped_key(x) == mapped_key(y) and same_time(x, y)
        ]
        fmt[
            "compared to the second"
            if any(
                not DMY.match(x.event_time) and not DMY.match(y.event_time)
                for x, y in m
            )
            else "compared to the minute (a dd/mm/yyyy side)"
        ] += 1
    print(f"mapped-only pairs by time comparison: {dict(fmt)}")

    h("1. Conflicting ids: does each version's content exist under another id?")
    tally = Counter()
    for k, v in sorted(conflict.items()):
        print(f"{k}")
        res = []
        for n, r in enumerate(v, 1):
            rt, mt = raw_twins(r), map_twins(r)
            res.append((bool(rt), bool(mt)))
            print(
                f"  version {n}: {r.where()}  type={r.kind}  raw match={len(rt)} mapped match={len(mt)}"
            )
            for o in mt + [o for o in rt if o not in mt]:
                print(
                    f"    = {o.event_id} {o.where()}  raw equal={o in rt}  same file={o.file == r.file}  "
                    f"other id {'before' if (o.seq, o.line) < (r.seq, r.line) else 'after'} this version  "
                    f"other id also conflicting={o.event_id in conflict}"
                )
                if o not in rt:
                    print(f"      version: {r.f}")
                    print(f"      other:   {o.f}")
        for name, i in (("raw", 0), ("mapped", 1)):
            hit = [str(n) for n, x in enumerate(res, 1) if x[i]]
            tally[name, "+".join(hit) or "none"] += 1
    for name in ("raw", "mapped"):
        print(
            f"versions with a match, {name}, count of ids: { {k[1]: c for k, c in sorted(tally.items()) if k[0] == name} }"
        )

    h("2. Same-content groups (raw)")
    cls, firsts = Counter(), Counter()
    for n, v in enumerate(groups, 1):
        has = [r for r in v if r.event_id in conflict]
        where = "same file" if len({r.file for r in v}) == 1 else "across files"
        cls["with conflicting id" if has else "no conflicting id", where] += 1
        if has:
            firsts["conflicting id" if v[0].event_id in conflict else "other id"] += 1
        print(
            f"group {n}: rows={len(v)} {where} type={v[0].kind} seen first={v[0].event_id}"
        )
        for r in v:
            ver = (
                f"conflicting, version {conflict[r.event_id].index(r) + 1}"
                if r.event_id in conflict
                else (
                    "identical repeat id" if r.event_id in repeat else "id occurs once"
                )
            )
            print(f"    {r.event_id} {r.where()}  {ver}")
    print(
        f"class, count of groups: { {' / '.join(k): c for k, c in sorted(cls.items())} }"
    )
    print(
        f"groups with a conflicting id, which id was seen first in the group: {dict(firsts)}"
    )
    print("-- purchase-family groups in full")
    for v in groups:
        if v[0].kind in FAMILY:
            for r in v:
                print(f"    {r.where()}: {r.f}")
            for k in sorted({r.event_id for r in v} & set(conflict)):
                for r in conflict[k]:
                    print(f"    all rows of conflicting id {k}: {r.where()}: {r.f}")
    print("-- groups with none of the conflicting ids, in full")
    for n, v in enumerate(groups, 1):
        if not any(r.event_id in conflict for r in v):
            print(f"  group {n}")
            for r in v:
                print(f"    {r.where()}: {r.f}")

    h("3. Purchase-family exposure")
    fam = [r for r in full if r.kind in FAMILY]
    grouped = {id(r) for v in groups for r in v}

    def delay_seconds(r):
        return None if r.t is None else (stamps[r.file] - r.t).total_seconds()

    nohdr = {n for n, f in first.items() if not f or f[0] != "event_id"}
    tests = [
        ("in-file identical repeat (all occurrences)", lambda r: r.event_id in repeat),
        ("conflicting id (either version)", lambda r: r.event_id in conflict),
        ("same-content group", lambda r: id(r) in grouped),
        ("GHp", lambda r: r.currency == "GHp"),
        (
            "unusable price (not a positive number as written)",
            lambda r: dec(r.unit_price) is None or dec(r.unit_price) <= 0,
        ),
        (
            "quantity <= 0",
            lambda r: dec(r.quantity) is not None and dec(r.quantity) <= 0,
        ),
        ("bad event_time", lambda r: r.t is None),
        ("headerless file", lambda r: r.file in nohdr),
        (
            "later than 300 s",
            lambda r: delay_seconds(r) is not None and delay_seconds(r) > 300,
        ),
        (
            "later than 1800 s",
            lambda r: delay_seconds(r) is not None and delay_seconds(r) > 1800,
        ),
    ]
    print(
        f"purchase-family rows={len(fam)} ({kinds(Counter(r.kind for r in fam))}) distinct event_id={len({r.event_id for r in fam})}"
    )
    hits = defaultdict(list)
    for name, fn in tests:
        sel = [r for r in fam if fn(r)]
        for r in sel:
            hits[id(r)].append(name)
        print(
            f"  {name}: {len(sel)}  (purchase={sum(r.kind == 'purchase' for r in sel)} checkout={sum(r.kind == 'checkout' for r in sel)})"
        )
        if name != "headerless file":
            for r in sel:
                print(f"      {r.where()} delay={delay_seconds(r)}: {r.f}")
        else:
            print(f"      by file: {dict(Counter(r.file for r in sel))}")
    short = [r for r in allrows if len(r.f) != 12]
    typed = [r for r in short if len(r.f) >= 7]
    print(
        f"  short row: 0 by definition (the {len(fam)} rows all have 12 fields). Of the {len(short)} short rows, "
        f"{len(typed)} carry an event_type: {dict(Counter(r.event_type for r in typed))}; {len(short) - len(typed)} do not"
    )
    print(
        f"rows in at least one category={len(hits)}; in none={len(fam) - len(hits)}; "
        f"by number of categories: {dict(sorted(Counter(len(x) for x in hits.values()).items()))}"
    )
    for r in fam:
        if len(hits[id(r)]) > 1:
            print(f"      {r.event_id} {r.where()}: {hits[id(r)]}")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "./landing")
