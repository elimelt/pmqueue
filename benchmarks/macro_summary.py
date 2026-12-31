#!/usr/bin/env python3
"""Turns the raw.jsonl of macro.sh into Markdown tables on stdout.

    macro_summary.py results/<name>
"""

import json
import os
import statistics
import sys

from summarize import describe, spread

ENGINES = ["pmqueue", "pmqueue-excl", "sqlite"]


def name_of(row):
    return row["scenario"].partition("@")[0]


def rate_of(row):
    return int(row["scenario"].partition("@")[2] or 0)


def table(rows, group, label_names, label, metrics):
    """For each group of runs one line per metric, and one column per engine."""
    engines = [e for e in ENGINES if any(r["engine"] == e for r in rows)]
    head = [*label_names, "", *engines]
    out = [
        "| " + " | ".join(head) + " |",
        "|" + " --- |" * (len(label_names) + 1) + " ---: |" * len(engines),
    ]
    for key in dict.fromkeys(map(group, rows)):
        runs = [r for r in rows if group(r) == key]
        for metric, value in metrics:
            cells = [spread([value(r) for r in runs if r["engine"] == e]) for e in engines]
            out.append("| " + " | ".join([*label(runs[0]), metric, *cells]) + " |")
    return "\n".join(out)


def field(name, scale=1):
    return lambda r: r[name] * scale


def main():
    directory = sys.argv[1]
    with open(os.path.join(directory, "raw.jsonl")) as f:
        rows = [json.loads(line) for line in f if line.strip()]
    with open(os.path.join(directory, "env.json")) as f:
        env = json.load(f)
    out = ["# Results of the application benchmarks", *describe(env)]
    out.append(
        "Each cell is the median of the trials, with the lowest and highest in brackets. "
        "`README.md` says what is measured."
    )

    def section(title, text, want, *args):
        chosen = [r for r in rows if want(r)]
        if chosen:
            if title:
                out.append(f"## {title}")
            out.extend([text, table(chosen, *args)])

    def processes(r):
        return [f"{r['threads']} + {r['threads']}"]

    delivery = [("p50, µs", field("p50_us")), ("p99, µs", field("p99_us"))]
    section(
        "Producer and consumer processes",
        "As fast as they can, with messages of 1,024 B. Pushes and acks are synced. The rate "
        "counts messages from the first push to the last ack. The latency is from the start of "
        "the push to the delivery. Here most of it is time spent in the queue behind other "
        "messages, so it says more about how producers and consumers compare than about speed.",
        lambda r: name_of(r) == "processes" and not rate_of(r),
        lambda r: r["threads"],
        ["processes"],
        processes,
        [("messages/s", field("ops_per_sec")), *delivery],
    )
    section(
        None,
        "The same with producers that send at a fixed rate, all together. Latency from when a "
        "message was due to its delivery. Lower is better.",
        lambda r: name_of(r) == "processes" and rate_of(r),
        lambda r: (r["threads"], rate_of(r)),
        ["processes", "messages/s"],
        lambda r: [*processes(r), f"{rate_of(r):,}"],
        delivery,
    )
    section(
        "Jobs at a fixed rate",
        "Jobs of 1,024 B arrive at a fixed rate in one process, and 8 workers take 1 ms for each. "
        "Pushes and acks are synced. Latency from when a job was due to when a worker has it, and "
        "to when it is acknowledged. \"Late\" is how long after the last arrival all were done: "
        "much more than a few ms means that the engine can't keep up. Lower is better.",
        lambda r: name_of(r) == "jobs",
        rate_of,
        ["jobs/s"],
        lambda r: [f"{rate_of(r):,}"],
        [
            *delivery,
            ("done p50, µs", field("done_p50_us")),
            ("done p99, µs", field("done_p99_us")),
            ("late, ms", field("late_ms")),
        ],
    )
    # One table for each durability class, never both in one.
    for durability, title in (("each", "synced"), ("none", "not synced")):
        section(
            f"Sustained load, {title}",
            "4 threads that each push a message and pop one, on top of a standing backlog. Sizes "
            "are 64 B to 16 KiB. The rate counts such pairs in each second of the run. Latency "
            "is that of single calls.",
            lambda r, d=durability: r["scenario"] == "sustained" and r["durability"] == d,
            lambda r: 0,
            [],
            lambda r: [],
            [
                ("pairs/s, median second", lambda r: statistics.median(r["per_sec"])),
                ("pairs/s, worst second", lambda r: min(r["per_sec"])),
                ("p99, µs", field("p99_us")),
                ("slowest call, ms", field("max_us", 1e-3)),
                ("live data at the end, MB", field("live_bytes", 1e-6)),
                ("file at the end, MB", field("file_bytes", 1e-6)),
                ("largest file, MB", field("peak_file_bytes", 1e-6)),
            ],
        )
    section(
        "After kill -9",
        "A process with 4 threads that push, claim and ack gets killed, several times in each "
        "run. Time from opening the queue to having claimed a message. Lower is better. No "
        "acknowledged push was missing in any run, or the run would have failed.",
        lambda r: r["scenario"] == "kill",
        lambda r: 0,
        [],
        lambda r: [],
        [
            ("median, µs", field("reopen_p50_us")),
            ("slowest, µs", field("reopen_max_us")),
            ("messages/s before the kill", field("ops_per_sec")),
        ],
    )
    print("\n\n".join(out))


if __name__ == "__main__":
    main()
