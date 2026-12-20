#!/usr/bin/env python3
"""Read-only oracle: gives every landed line exactly one outcome. Standard library only.

Usage:  python3 -I tools/oracle.py ./landing > evidence/findings/oracle_<UTC>.txt
        python3 -I tools/oracle.py ./landing --lines      (one CSV row per line, for jobs/reconcile.py)

Files are read in landing order (modification time to the millisecond, then the number in the name), and
each file line by line. The first rule that applies wins:
  1 header_line                  the first 12 fields are the field names (jobs/feed_format.py); more may follow
  2 truncated_row                fewer than 12 fields, or fewer than the file's header has
    unexpected_columns           more fields than the file's header has (12 when there is no header), or more than 13
                                 (jobs/feed_format.py). A line with 13 fields under a header of 13 names is used:
                                 the first 12 are the event, the 13th is kept as extra_value
  2b missing_event_id            empty or ASCII whitespace only, before duplicate checks
  3 bad_event_time               event_time cannot be read
  4 unmapped_value               event_type not on the list, or category not on the list while the
                                 product is unknown
  5 invalid_purchase_quantity    purchase with quantity <= 0 or not a whole number (other types pass)
  6 dup_id                       event_id already inserted with the same first 12 fields
  7 id_reused                    event_id already inserted with different fields
  8 suspected_content_duplicate  same signature as an inserted row under another event_id
  9 inserted
A line stopped by rules 2-5 (including 2b), 7 or 8 is quarantined. If the same text is already quarantined for the same
reason it is counted as dup_quarantined instead. Only an inserted row claims its event_id and signature.
An inserted row with a quantity that is not a whole number above 0 (a view or cart add) is stored with quantity
NULL, the text as sent in quantity_raw and is_quantity_invalid set.

Signature: session, product_id, canonical event_type, event_time in UTC to the second. A row has none,
and so cannot match, when session_id is blank or its time is dd/mm/yyyy (no seconds).

Category: the product's, when the product is known (category_source = product); otherwise the written
one with its spelling corrected (category_source = feed). Known products are the four-digit ids on rows
with a standard-spelling category, read from the same files.
"""

import csv
import re
import sys
from collections import Counter, defaultdict
from datetime import datetime
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from probe_candidates import COLS, DMY, NAME, ORDER, Row, dec, h
from probe_category import STANDARD, canonical

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
from feed_format import FIELDS, is_header, width_outcomes

QUARANTINED = [
    "truncated_row",
    "unexpected_columns",
    "missing_event_id",
    "bad_event_time",
    "unmapped_value",
    "invalid_purchase_quantity",
    "id_reused",
    "suspected_content_duplicate",
]
OUTCOMES = [
    "header_line",
    "truncated_row",
    "unexpected_columns",
    "missing_event_id",
    "bad_event_time",
    "unmapped_value",
    "invalid_purchase_quantity",
    "dup_id",
    "id_reused",
    "suspected_content_duplicate",
    "dup_quarantined",
    "inserted",
]


def landed(folder):
    """Every physical line in landing order: (row, text without its line ending)."""
    for _, seq, p in sorted(
        (p.stat().st_mtime_ns // 1_000_000, int(m.group(1)), p)
        for p in Path(folder).iterdir()
        if (m := NAME.match(p.name))
    ):
        with p.open(encoding="utf-8", newline="") as fh:
            for n, line in enumerate(fh, 1):
                yield (
                    Row(p.name, seq, n, next(csv.reader([line]), [])),
                    line.rstrip("\r\n"),
                )


def product_categories(folder):
    seen = defaultdict(Counter)
    for r, _ in landed(folder):
        if (
            len(r.f) == 12
            and re.fullmatch(r"\d{4}", r.product_id)
            and r.category in STANDARD
        ):
            seen[r.product_id][r.category] += 1
    clash = [p for p, c in seen.items() if len(c) > 1]
    if clash:
        raise SystemExit(f"products with more than one standard category: {clash}")
    return {p: next(iter(c)) for p, c in seen.items()}, sum(
        sum(c.values()) for c in seen.values()
    )


def signature(r):
    if not r.session_id.strip() or DMY.match(r.event_time):
        return None
    return r.session_id, r.product_id, r.kind, r.t.replace(microsecond=0)


class Router:
    def __init__(self, products):
        self.products, self.ids, self.sigs, self.held = products, {}, {}, set()
        self.header_width = len(
            FIELDS
        )  # names on the file's first line if it is a header, else 12

    def category(self, r):
        known = self.products.get(r.product_id)
        return (known, "product") if known else (canonical(r.category), "feed")

    def rule(self, r):
        if r.line == 1:
            self.header_width = len(r.f) if is_header(r.f) else len(FIELDS)
        if is_header(r.f):
            return "header_line", None
        short, long = width_outcomes(len(r.f), self.header_width)
        if short:
            return "truncated_row", None
        if long:
            return "unexpected_columns", None
        if not r.event_id.strip(" \t\n\v\f\r"):
            return "missing_event_id", None
        if r.t is None:
            return "bad_event_time", None
        if r.kind.startswith("UNMAPPED") or self.category(r)[0].startswith("UNMAPPED"):
            return "unmapped_value", None
        q = dec(r.quantity)
        if r.kind == "purchase" and (q is None or q <= 0 or q % 1):
            return "invalid_purchase_quantity", None
        if r.event_id in self.ids:
            old = self.ids[r.event_id]
            return "dup_id" if old.f[: len(FIELDS)] == r.f[
                : len(FIELDS)
            ] else "id_reused", old
        s = signature(r)
        if s is not None and s in self.sigs:
            return "suspected_content_duplicate", self.sigs[s]
        self.ids[r.event_id] = r
        if s is not None:
            self.sigs[s] = r
        return "inserted", None

    def route(self, r, text):
        o, old = self.rule(r)
        if o in QUARANTINED:
            if (o, text) in self.held:
                return "dup_quarantined", old
            self.held.add((o, text))
        return o, old


def route(folder):
    """Yields (row, outcome, the earlier row it was judged against)."""
    router = Router(product_categories(folder)[0])
    for r, text in landed(folder):
        yield (r, *router.route(r, text))


def table(title, names, pick, width=30):
    print(
        f"  {title:{width}s}" + "".join(f"{k:>13s}" for k in ORDER) + f"{'total':>8s}"
    )
    tot = Counter()
    for n in names:
        c = Counter(r.kind for r in pick(n))
        tot += c
        print(
            f"  {n:{width}s}"
            + "".join(f"{c[k]:13d}" for k in ORDER)
            + f"{sum(c.values()):8d}"
        )
    print(
        f"  {'total':{width}s}"
        + "".join(f"{tot[k]:13d}" for k in ORDER)
        + f"{sum(tot.values()):8d}"
    )


def stored_price(row):
    """Mirror DECIMAL(18,4), currency conversion, then positive DECIMAL(12,2)."""
    text = row.unit_price.strip()
    if row.currency not in {"GHp", "GHS"} or not re.fullmatch(
        r"[+-]?(?:[0-9]+\.?[0-9]*|\.[0-9]+)(?:[eE][+-]?[0-9]+)?", text
    ):
        return None
    try:
        price = Decimal(text)
        if not 0 < price < 10**14:
            return None
        price = price.quantize(Decimal("0.0001"), ROUND_HALF_UP)
        if row.currency == "GHp":
            price /= 100
        price = price.quantize(Decimal("0.01"), ROUND_HALF_UP)
    except InvalidOperation:
        return None
    return price if 0 < price < 10**10 else None


def stored_quantity(text):
    """The quantity raw_events holds: a whole number above 0, otherwise empty (NULL). The text as sent is kept apart."""
    text = text.strip()
    return (
        str(int(text))
        if re.fullmatch(r"[+-]?\d+", text) and 0 < int(text) < 2**31
        else ""
    )


def export_lines(folder):
    """Every line with its outcome, and the values expected in raw_events when it is inserted."""
    router = Router(product_categories(folder)[0])
    w = csv.writer(sys.stdout)
    w.writerow(
        [
            "source_file",
            "line_no",
            "outcome",
            "event_id",
            "event_time",
            "event_type",
            "category",
            "category_source",
            "price_ghs",
            "quantity",
            "extra_value",
            "raw_line",
        ]
    )
    for r, text in landed(folder):
        o, _ = router.route(r, text)
        price = stored_price(r) if o == "inserted" else None
        values = (
            [
                r.event_id,
                r.t.isoformat(),
                r.kind,
                *router.category(r),
                "" if price is None else price,
                stored_quantity(r.quantity),
                *(r.f[len(FIELDS) :] or [""]),
            ]
            if o == "inserted"
            else [""] * 8
        )
        w.writerow([r.file, r.line, o, *values, text])


def main(folder):
    products, clean = product_categories(folder)
    router = Router(products)
    out = [(r, *router.route(r, text)) for r, text in landed(folder)]
    n = Counter(o for _, o, _ in out)
    physical = sum(
        len(p.read_bytes().splitlines())
        for p in Path(folder).iterdir()
        if NAME.match(p.name)
    )

    h("1. Outcome of every line")
    for o in OUTCOMES:
        print(f"  {n[o]:5d}  {o}")
    print(
        f"  {sum(n.values()):5d}  TOTAL; physical lines counted separately={physical}; equal={sum(n.values()) == physical}"
    )
    print(f"  lines stored in quarantine={sum(n[o] for o in QUARANTINED)}")

    h(
        "2. Outcome by event_type (header, truncated and over-long lines have no reliable type)"
    )
    typed = [
        o
        for o in OUTCOMES
        if o not in ("header_line", "truncated_row", "unexpected_columns")
    ]
    table("outcome", typed, lambda o: [r for r, x, _ in out if x == o])

    ins = [r for r, o, _ in out if o == "inserted"]
    h("3. Inserted rows by category and event_type")
    table(
        "category",
        STANDARD,
        lambda c: [r for r in ins if router.category(r)[0] == c],
        24,
    )

    h("4. Where the category came from, inserted rows")
    print(
        f"known products={len(products)}, from {clean} rows with a standard-spelling category"
    )
    for p in sorted(products):
        print(f"    {p} {products[p]}")
    src = Counter(router.category(r)[1] for r in ins)
    print(f"category_source: product={src['product']} feed={src['feed']}")
    moved = [r for r in ins if router.category(r)[0] != canonical(r.category)]
    print(
        f"rows whose category differs from the written one after spelling is corrected={len(moved)} "
        f"by event type: { {k: sum(r.kind == k for r in moved) for k in ORDER} }"
    )
    print(
        f"moves (written -> used): { {f'{a} -> {b}': c for (a, b), c in Counter((canonical(r.category), router.category(r)[0]) for r in moved).most_common()} }"
    )

    h("5. purchase and checkout rows that are not inserted")
    fam = [x for x in out if x[1] in typed and x[0].kind in ("purchase", "checkout")]
    miss = [x for x in fam if x[1] != "inserted"]
    print(f"rows={len(fam)} inserted={len(fam) - len(miss)} not inserted={len(miss)}")
    for r, o, old in miss:
        print(f"  {o}: {r.where()}: {r.f}")
        if old:
            print(f"      against {old.where()}: {old.f}")

    h("6. Rows judged against an earlier row")
    for o in ("dup_id", "id_reused", "suspected_content_duplicate"):
        sel = [(r, old) for r, x, old in out if x == o]
        print(
            f"-- {o}: {len(sel)}; in the same file as the earlier row={sum(r.file == old.file for r, old in sel)}"
        )
        kinds_ = Counter()
        for r, old in sel:
            print(
                f"  {r.kind} {r.event_id} {r.where()}  <- {old.event_id} {old.where()}"
            )
            if o == "suspected_content_duplicate":
                d = [
                    (c, a, b) for c, a, b in zip(COLS[1:], old.f[1:], r.f[1:]) if a != b
                ]
                names = {c for c, _, _ in d}
                kinds_[
                    "as written"
                    if not d
                    else "spelling or time format only"
                    if names <= {"event_time", "event_type", "category"}
                    else "other columns too"
                ] += 1
                print(f"      columns written differently: {d}")
        if kinds_:
            print(f"  compared with the earlier row: {dict(kinds_)}")

    h("7. Rows the signature cannot judge")
    reach = [r for r, o, _ in out if o in ("inserted", "suspected_content_duplicate")]
    print(
        f"rows reaching rule 8={len(reach)}; without a signature={sum(signature(r) is None for r in reach)} "
        f"(blank session_id={sum(not r.session_id.strip() for r in reach)}, "
        f"dd/mm/yyyy time={sum(bool(DMY.match(r.event_time)) for r in reach)})"
    )

    h("8. Attributes of inserted rows")

    def delay_seconds(r):
        return (
            datetime.strptime(NAME.match(r.file).group(2), "%Y%m%dT%H%M%S") - r.t
        ).total_seconds()

    for name, fn in (
        ("later than 300 s", lambda r: delay_seconds(r) > 300),
        ("later than 1800 s", lambda r: delay_seconds(r) > 1800),
        ("priced in GHp", lambda r: r.currency == "GHp"),
        (
            "unusable price",
            lambda r: stored_price(r) is None,
        ),
        ("quantity <= 0", lambda r: dec(r.quantity) <= 0),
        ("blank product_id", lambda r: not r.product_id.strip()),
        ("five-digit product_id", lambda r: len(r.product_id) == 5),
        ("blank session_id", lambda r: not r.session_id.strip()),
        ("event date before 2026-12-16 UTC", lambda r: r.t < datetime(2026, 12, 16)),
    ):
        sel = [r for r in ins if fn(r)]
        print(
            f"  {name:34s} {len(sel):4d}  "
            + " ".join(f"{k}={sum(r.kind == k for r in sel)}" for k in ORDER)
        )

    h("9. Simulated replay: every line routed a second time against the same state")
    again = Counter(router.route(r, text)[0] for r, text in landed(folder))
    for o in OUTCOMES:
        print(f"  {again[o]:5d}  {o}")
    print(
        f"  {sum(again.values()):5d}  TOTAL; newly stored={again['inserted'] + sum(again[o] for o in QUARANTINED)}"
    )


if __name__ == "__main__":
    args = [a for a in sys.argv[1:] if a != "--lines"]
    (export_lines if "--lines" in sys.argv else main)(args[0] if args else "./landing")
