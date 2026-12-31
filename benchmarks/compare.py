#!/usr/bin/env python3
"""Compares the two sides in the raw results of ab.sh, as a table on stdout.

    compare.py ab-last.jsonl
"""

import json
import statistics
import sys

from summarize import spread


def metrics(row):
    """What to compare for this case: name, value, and whether more is better."""
    name, _, rate = row["scenario"].partition("@")
    if name == "sustained":
        yield "pairs/s, median second", lambda r: statistics.median(r["per_sec"]), True
        yield "pairs/s, worst second", lambda r: min(r["per_sec"]), True
        yield "p99, µs", lambda r: r["p99_us"], False
        yield "file / live data", lambda r: r["file_bytes"] / r["live_bytes"], False
    elif name == "kill":
        yield "reopen p50, µs", lambda r: r["reopen_p50_us"], False
    elif name.startswith("open"):
        yield "p50, µs", lambda r: r["p50_us"], False
    else:
        if not rate:
            yield "messages/s", lambda r: r["ops_per_sec"], True
        if rate or name == "roundtrip":
            yield "p50, µs", lambda r: r["p50_us"], False
            yield "p99, µs", lambda r: r["p99_us"], False


def main():
    with open(sys.argv[1]) as f:
        rows = [json.loads(line) for line in f if line.strip()]

    def case(r):
        return tuple(r[k] for k in ("scenario", "durability", "size", "threads", "engine"))

    lines = [["case", "metric", "A", "B", "B / A", "lowest to highest", "B better"]]
    for key in dict.fromkeys(map(case, rows)):
        sides = {
            side: {r["trial"]: r for r in rows if case(r) == key and r["side"] == side}
            for side in "ab"
        }
        for name, value, more_is_better in metrics(next(iter(sides["a"].values()))):
            a, b = ([value(sides[side][t]) for t in sorted(sides["a"])] for side in "ab")
            # The two runs of a trial are neighbours, so they had about the same
            # conditions. Comparing them gives less noise than comparing medians.
            ratios = [y / x if x else 1.0 for x, y in zip(a, b)]
            wins = sum(y > x if more_is_better else y < x for x, y in zip(a, b))
            lines.append(
                [
                    " ".join(map(str, key)),
                    name,
                    spread(a),
                    spread(b),
                    f"{statistics.median(ratios):.2f}",
                    f"{min(ratios):.2f}–{max(ratios):.2f}",
                    f"{wins} of {len(a)}",
                ]
            )

    widths = [max(len(line[i]) for line in lines) for i in range(len(lines[0]))]
    lines.insert(1, ["-" * w for w in widths])
    for line in lines:
        cells = (c.ljust(w) if i < 2 else c.rjust(w) for i, (c, w) in enumerate(zip(line, widths)))
        print("| " + " | ".join(cells) + " |")


if __name__ == "__main__":
    main()
