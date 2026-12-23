#!/usr/bin/env python3
"""Turns results/<name>/raw.jsonl into Markdown tables on stdout.

    summarize.py results/<name>
"""

import json
import os
import statistics
import sys

ENGINES = ["java", "pmqueue", "pmqueue-excl", "sqlite", "queue-file"]

NAMES = {
    "push1": "push",
    "pop1": "pop",
    "push64": "push, 64 at a time",
    "pop64": "pop, 64 at a time",
    "claim1": "claim + ack",
    "claim64": "claim + ack, 64 at a time",
    "roundtrip": "push + pop",
    "mt-push1": "push",
    "mt-pop1": "pop",
    "open5k": "5,000",
    "open200k": "200,000",
}


def human(x):
    """Three significant digits, with thousands and millions spelled K and M."""
    for limit, unit in ((1e6, "M"), (1e3, "K"), (1, "")):
        if x >= limit * 0.9995:
            x /= limit
            digits = 0 if x >= 99.95 else 1 if x >= 9.995 else 2
            return f"{x:.{digits}f}{unit}"
    return f"{x:.2f}"


def spread(v):
    """The median, with the range in brackets."""
    if len(v) < 2:
        return human(v[0]) if v else ""
    return f"{human(statistics.median(v))} ({human(min(v))}–{human(max(v))})"


class Results:
    def __init__(self, rows):
        self.cells = {}
        for r in rows:
            key = (r["scenario"], r["durability"], r["size"], r["threads"])
            self.cells.setdefault(key, {}).setdefault(r["engine"], []).append(r)

    def keys(self, want):
        """The cases that match, in the order in which they first ran."""
        return [k for k in self.cells if want(*k)]

    def values(self, key, engine, field):
        return [r[field] for r in self.cells[key].get(engine, [])]

    def cell(self, key, engine, field):
        return spread(self.values(key, engine, field))

    def speedup(self, key, engine, field, lower_is_better):
        java, own = self.values(key, "java", field), self.values(key, engine, field)
        if not java or not own:
            return ""
        ratio = statistics.median(own) / statistics.median(java)
        return f"{human(1 / ratio if lower_is_better else ratio)}x"

    def table(self, keys, label_names, label, field="ops_per_sec", lower_is_better=False):
        """One row per case, one column per engine that has results."""
        engines = [e for e in ENGINES if any(self.values(k, e, field) for k in keys)]
        compare = [e for e in engines if e.startswith("pmqueue")] if "java" in engines else []
        head = label_names + engines + [f"{e} vs java" for e in compare]
        out = [
            "| " + " | ".join(head) + " |",
            "|" + " --- |" * len(label_names) + " ---: |" * (len(head) - len(label_names)),
        ]
        for k in keys:
            row = label(*k) + [self.cell(k, e, field) for e in engines]
            row += [self.speedup(k, e, field, lower_is_better) for e in compare]
            out.append("| " + " | ".join(row) + " |")
        return "\n".join(out)


def by_size(scenario, _durability, size, _threads):
    return [NAMES[scenario], f"{size:,} B"]


def by_threads(scenario, _durability, _size, threads):
    return [NAMES[scenario], str(threads)]


def by_messages(scenario, _durability, _size, _threads):
    return [NAMES[scenario]]


def describe(env):
    """What the results depend on, as paragraphs."""
    delay = env["sync_delay_us"]
    java = f"Java: {env['java']}. " if "java" in env else ""
    baseline = f", Java baseline at {env['java_baseline_commit'][:7]}" if java else ""
    tape = f"queue-file {env['queue_file']}. " if java else ""
    yield (
        f"{env['cpu']}, {env['cpus']} CPUs, {env['kernel']}. The queue files are on "
        f"{env['data_filesystem']} ({env['data_mount_options']}). "
        f"{java}{env['rustc']}. SQLite {env['sqlite']}. "
        f"{tape}pmqueue at {env['pmqueue_commit'][:7]}"
        f"{' with uncommitted changes' if env['pmqueue_uncommitted_changes'] else ''}"
        f"{baseline}. Trials: {env['trials']}."
    )
    if delay:
        yield f"**Every fsync and fdatasync was made {delay:,} µs slower, for all engines.**"
    if "nobarrier" in env["data_mount_options"].split(","):
        yield (
            "**The file system is mounted with `nobarrier`: a sync writes the data to the disk "
            "but does not flush the disk's own cache, so syncs are cheaper here than on most "
            "machines, and may not survive a loss of power.**"
        )


def main():
    directory = sys.argv[1]
    with open(os.path.join(directory, "raw.jsonl")) as f:
        results = Results(json.loads(line) for line in f if line.strip())
    with open(os.path.join(directory, "env.json")) as f:
        env = json.load(f)

    out = ["# Benchmark results", *describe(env)]
    out.append(
        "Each cell is the median of the trials, with the lowest and highest in brackets. "
        "`README.md` says what the durability classes mean."
    )

    def section(title, text, want, *args, **kwargs):
        keys = results.keys(want)
        if keys:
            if title:
                out.append(f"## {title}")
            out.append(text)
            out.append(results.table(keys, *args, **kwargs))

    size_labels = (["operation", "payload"], by_size)
    section(
        "Synced per operation, one thread",
        "Messages per second, or pairs of push and pop per second. Every call is on disk before "
        "it returns. A claim itself is not synced, its ack is.",
        lambda s, d, _z, _t: d == "each" and not s.startswith("mt-"),
        *size_labels,
    )
    for i, (field, text) in enumerate(
        (("p50_us", "Median"), ("p99_us", "99th percentile"), ("max_us", "Maximum"))
    ):
        section(
            "Synced per operation, latency" if i == 0 else None,
            f"{text} time in µs for a push followed by a pop, both synced. Lower is better.",
            lambda s, d, _z, _t: d == "each" and s == "roundtrip",
            *size_labels,
            field=field,
            lower_is_better=True,
        )
    section(
        "Synced per operation, many threads",
        "Messages of 1,024 B per second, all threads together, on one queue.",
        lambda s, d, _z, _t: d == "each" and s.startswith("mt-"),
        ["operation", "threads"],
        by_threads,
    )
    section(
        "Synced per 64 messages",
        "Messages per second. One sync covers 64 messages. pmqueue, SQLite and queue-file return "
        "once the 64 are on disk. Java's offer returns before that, so a crash can lose up to 63 "
        "messages that it accepted; its time includes closing the queue, which writes the rest. "
        "Java can't poll in batches.",
        lambda _s, d, _z, _t: d == "batch",
        *size_labels,
    )
    section(
        "Not synced",
        "Messages per second. Every call hands its data to the operating system before it "
        "returns, so it survives a crash of the process but not a loss of power. Java has no "
        "such mode.",
        lambda s, d, _z, _t: d == "none" and not s.startswith("mt-"),
        *size_labels,
    )
    section(
        "Not synced, many threads",
        "Messages of 1,024 B per second, all threads together, on one queue.",
        lambda s, d, _z, _t: d == "none" and s.startswith("mt-"),
        ["operation", "threads"],
        by_threads,
    )
    section(
        "Opening a queue",
        "Median time in µs to open a queue that holds messages of 1,024 B, see whether it is "
        "empty, and close it. The file is in the page cache. Lower is better.",
        lambda _s, d, _z, _t: d == "open",
        ["messages in the queue"],
        by_messages,
        field="p50_us",
        lower_is_better=True,
    )
    print("\n\n".join(out))


if __name__ == "__main__":
    main()
