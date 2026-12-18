"""Compare two retained load folders with the same oracle. Run from the repo root.

python3 -I tools/compare_load_inputs.py landing_load_spark_78 landing_load_single_78
Requires the original file modification times. Reads no database and prints no customer data.
"""

import argparse
import sys
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from oracle import route


def inspect_folder(folder):
    records = {}
    outcomes = Counter()
    purchases = Counter()
    for row, outcome, _ in route(folder):
        key = (row.seq, row.line)
        if key in records:
            raise ValueError(f"{folder}: repeated file sequence and line {key}")
        records[key] = (row.f, outcome)
        outcomes[outcome] += 1
        if getattr(row, "kind", None) == "purchase":
            purchases[outcome] += 1
    if not records:
        raise ValueError(f"No input rows in {folder}")
    print(f"{folder}: files={len({key[0] for key in records})} lines={len(records)}")
    print("Purchase outcomes:", dict(sorted(purchases.items())))
    return records, outcomes


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("spark", type=Path)
    parser.add_argument("single", type=Path)
    args = parser.parse_args()
    left, spark = inspect_folder(args.spark)
    right, single = inspect_folder(args.single)
    print(
        "Outcome                          Spark   Single    Delta (Spark minus single)"
    )
    for name in sorted(spark.keys() | single.keys()):
        print(
            f"{name:30} {spark[name]:7} {single[name]:8} {spark[name] - single[name]:+8}"
        )
    print("Unpaired sequence/line positions:", len(left.keys() ^ right.keys()))
    changed = Counter()
    for key in left.keys() & right.keys():
        first, before = left[key]
        second, after = right[key]
        if first[:1] + first[2:] != second[:1] + second[2:]:
            comparison = "other fields differ"
        elif first != second:
            comparison = "only time field differs"
        else:
            comparison = "all fields match"
        if before != after:
            changed[comparison, before, after] += 1
    print(
        "Changed outcomes by position, Spark to single. Positions do not prove identity."
    )
    for (comparison, before, after), count in sorted(changed.items()):
        print(f"{comparison}: {before} -> {after} = {count}")


if __name__ == "__main__":
    main()
