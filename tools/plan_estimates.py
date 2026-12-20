"""Reads the output of tools/explain_routing.py --all and, for each statement of one round, gives the worst gap
between the rows PostgreSQL expected and the rows it got, over every plan node (per loop, as EXPLAIN prints
them, never below 1), with the statement's time. Round 1 sees the whole batch; later rounds see only the lines
still open, so their gaps are small in absolute terms. Statements outside the rounds are shown as round 0.
Usage:  python3 tools/plan_estimates.py evidence/routing/explain_<...>.txt [LIMIT=100]"""

import argparse
import re
from collections import OrderedDict
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("path", type=Path)
    parser.add_argument("limit", type=float, nargs="?", default=100)
    args = parser.parse_args()
    limit = args.limit
    rows, key = OrderedDict(), None
    for line in args.path.read_text().splitlines():
        if m := re.match(r"== (?:round (\d+) )?(\w[\w: ]*?), ([\d.]+) s", line):
            key = (int(m.group(1) or 0), m.group(2))
            rows[key] = [1.0, "", float(m.group(3))]
        elif key and (
            m := re.search(
                r"^\s*(?:->\s+)?(.*?)\s+\(cost=\S+ rows=(\d+) width=\d+\) \(actual time=\S+ rows=(\d+) loops=(\d+)\)",
                line,
            )
        ):
            est, got = max(int(m.group(2)), 1), max(int(m.group(3)), 1)
            ratio = max(est, got) / min(est, got)
            if ratio > rows[key][0]:
                rows[key][:2] = [
                    ratio,
                    f"{m.group(1)}: expected {m.group(2)}, got {m.group(3)}",
                ]
    print(f"{args.path}: worst estimate gap per statement; limit {limit:g}x")
    for (rnd, name), (ratio, node, secs) in rows.items():
        print(
            f"  round {rnd}  {'YES' if ratio > limit else 'no ':3s} {ratio:9.1f}x  {secs:6.3f} s  {name}"
            + (f"   [{node[:90]}]" if ratio > limit else "")
        )


if __name__ == "__main__":
    main()
