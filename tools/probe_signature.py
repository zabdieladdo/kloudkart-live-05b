#!/usr/bin/env python3
"""Read-only: price check on category disagreements, and an identity-only content signature.

Usage:  python3 -I tools/probe_signature.py ./landing > evidence/findings/probe3f_<UTC>.txt

Standard library only. Reuses oracle.py, probe_category.py and probe_candidates.py (same folder).
Signatures compared, both requiring a non-blank session_id and a time that carries seconds:
  full      the first oracle's: session, customer, product, category, event_type, second, quantity,
            price, currency, device, city
  identity  session, product_id, canonical event_type, second
Both are applied to the same rows: those that pass oracle rules 1 to 6, in oracle order.
"""

import re
import sys
from collections import Counter, defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from oracle import route
from probe_candidates import COLS, DMY, h, kinds, load
from probe_category import STANDARD, canonical, cedis


def signature(r):
    if not r.session_id.strip() or DMY.match(r.event_time):
        return None
    return (
        r.session_id,
        r.customer_id,
        r.product_id,
        canonical(r.category),
        r.kind,
        r.t.replace(microsecond=0),
        *r.f[7:],
    )


def identity(r):
    return (
        None
        if signature(r) is None
        else (r.session_id, r.product_id, r.kind, r.t.replace(microsecond=0))
    )


def main(folder):
    full = [r for r in load(folder)[0] if len(r.f) == 12]
    four = [r for r in full if re.fullmatch(r"\d{4}", r.product_id)]
    cats, prices = defaultdict(Counter), defaultdict(Counter)
    for r in four:
        cats[r.product_id][canonical(r.category)] += 1
        if r.currency == "GHS" and cedis(r) is not None:
            prices[r.product_id][cedis(r)] += 1
    usual = {p: c.most_common(1)[0][0] for p, c in cats.items()}
    price = {p: c.most_common(1)[0][0] for p, c in prices.items()}

    h(
        "a. Rows whose category disagrees with the product: does the price fit the product?"
    )
    bad = [r for r in four if canonical(r.category) != usual[r.product_id]]
    res = Counter()
    for r in bad:
        x = cedis(r)
        k = (
            "no usable price"
            if x is None
            else "equals product price"
            if x == price[r.product_id]
            else "differs"
        )
        res[k] += 1
        others = sorted(
            p for p in price if price[p] == x and usual[p] == canonical(r.category)
        )
        print(
            f"  {k}: {r.where()} {r.event_id} {r.kind} product={r.product_id} written={r.category!r} "
            f"usual={usual[r.product_id]!r} price={r.unit_price} {r.currency} product price={price[r.product_id]} "
            f"products in the written category at this price={others}"
        )
    print(
        f"products with more than one GHS price={sum(len(c) > 1 for c in prices.values())}"
    )
    print(
        f"rows={len(bad)} variant spelling={sum(r.category not in STANDARD for r in bad)}: "
        + ", ".join(
            f"{k}={res[k]}"
            for k in ("equals product price", "differs", "no usable price")
        )
    )

    h("b. Identity-only signature against the full signature")
    reach = [
        r
        for r, o, _ in route(folder)
        if o in ("inserted", "suspected_content_duplicate")
    ]
    hits = {}
    for name, fn in (("full", signature), ("identity", identity)):
        seen, hits[name] = {}, {}
        for r in reach:
            s = fn(r)
            if s is None:
                continue
            if s in seen:
                hits[name][r.event_id] = (r, seen[s])
            else:
                seen[s] = r
        rows = [r for r, _ in hits[name].values()]
        print(
            f"{name:9s} rows with a signature={sum(fn(r) is not None for r in reach)} "
            f"flagged={len(rows)} by event type: {kinds(Counter(r.kind for r in rows))}"
        )
    extra = [v for k, v in hits["identity"].items() if k not in hits["full"]]
    print(f"rows reaching the content rule={len(reach)}")
    print(
        f"extra pairs under identity={len(extra)}; flagged by full but not identity={len(set(hits['full']) - set(hits['identity']))}"
    )
    print(
        f"flagged rows with a blank product_id={sum(not r.product_id.strip() for r, _ in hits['identity'].values())}"
    )
    for r, old in extra:
        print(f"  earlier {old.where()}: {old.f}")
        print(f"  later   {r.where()}: {r.f}")
        print(
            f"  columns that differ: {[c for c, a, b in zip(COLS[1:], old.f[1:], r.f[1:]) if a != b]}"
        )


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "./landing")
