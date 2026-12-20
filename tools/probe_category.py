#!/usr/bin/env python3
"""Read-only: does the category agree with the product? Standard library only.

Usage:  python3 -I tools/probe_category.py ./landing > evidence/findings/probe3e_category_<UTC>.txt

Base: rows with exactly 12 fields. "Canonical" = one of the four standard names after trimming,
lower-casing and reading '&' as 'and'. A product's usual category is the most frequent canonical
category on its rows. "line" is the physical line, header = line 1.
"""

import re
import sys
from collections import Counter, defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from probe_candidates import dec, h, kinds, load

STANDARD = ("Phones and Accessories", "Appliances", "Fashion", "Groceries")


def fold(v):
    return " ".join(v.strip().lower().replace("&", "and").split())


CANON = {fold(c): c for c in STANDARD}


def canonical(v):
    return CANON.get(fold(v), "UNMAPPED:" + v)


def cedis(r):
    d = dec(r.unit_price)
    return None if d is None or d <= 0 else d / 100 if r.currency == "GHp" else d


def main(folder):
    full = [r for r in load(folder)[0] if len(r.f) == 12]
    four = [r for r in full if re.fullmatch(r"\d{4}", r.product_id)]
    by = defaultdict(Counter)
    for r in four:
        by[r.product_id][canonical(r.category)] += 1
    usual = {p: c.most_common(1)[0][0] for p, c in by.items()}
    variant = [r for r in full if r.category not in STANDARD]

    h("0. Base")
    print(
        f"rows with 12 fields={len(full)} with a four-digit product_id={len(four)} other={len(full) - len(four)}"
    )
    print(
        f"variant-spelling rows={len(variant)}, with a four-digit product_id={sum(r in four for r in variant)}"
    )
    print(
        f"category values that map to no standard name={sum(canonical(r.category).startswith('UNMAPPED') for r in full)}"
    )

    h("1. Canonical categories per four-digit product_id, after mapping spellings")
    for p in sorted(by):
        print(
            f"  {p}: rows={sum(by[p].values())} usual={usual[p]!r} all={dict(by[p].most_common())}"
        )
    print(
        f"products={len(by)}; with more than one canonical category={sum(len(c) > 1 for c in by.values())}; "
        f"with exactly one={sum(len(c) == 1 for c in by.values())}"
    )

    h("2. Agreement with the product's usual category, by spelling")
    for name, sel in (
        ("variant spelling", [r for r in four if r.category not in STANDARD]),
        ("standard spelling", [r for r in four if r.category in STANDARD]),
    ):
        bad = [r for r in sel if canonical(r.category) != usual[r.product_id]]
        print(
            f"{name}: rows={len(sel)} agree={len(sel) - len(bad)} disagree={len(bad)}  "
            f"disagreeing by event type: {kinds(Counter(r.kind for r in bad))}"
        )
    print("-- every variant-spelling row")
    for r in variant:
        u = usual.get(r.product_id)
        print(
            f"  {'agree   ' if canonical(r.category) == u else 'disagree'} {r.where()} {r.event_id} {r.kind} "
            f"product={r.product_id!r} written={r.category!r} usual={u!r}"
        )

    h("3. Rows without a four-digit product_id")
    price = defaultdict(set)
    for r in four:
        if r.currency == "GHS" and cedis(r) is not None:
            price[cedis(r)].add(r.product_id)
    for name, sel in (
        ("blank", [r for r in full if not r.product_id.strip()]),
        ("five-digit", [r for r in full if re.fullmatch(r"\d{5}", r.product_id)]),
    ):
        hit = [r for r in sel if price.get(cedis(r))]
        same = [
            r
            for r in hit
            if canonical(r.category) in {usual[p] for p in price[cedis(r)]}
        ]
        print(
            f"{name}: rows={len(sel)} distinct ids={len({r.product_id for r in sel})} by event type: {kinds(Counter(r.kind for r in sel))}"
        )
        print(
            f"  price in cedis equals the price of a four-digit product={len(hit)}; "
            f"and the category equals that product's usual category={len(same)}"
        )
        for r in sel:
            print(
                f"    {r.where()} {r.kind} product={r.product_id!r} category={r.category!r} price={r.unit_price} {r.currency} "
                f"same price as={sorted(price.get(cedis(r), []))}"
            )


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "./landing")
