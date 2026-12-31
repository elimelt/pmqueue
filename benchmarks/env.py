"""Describes the machine and the versions under test, as JSON. Used by run.sh,
and by macro.sh with "-" for the Java arguments."""

import datetime
import json
import os
import re
import subprocess
import sys


def run(*cmd):
    p = subprocess.run(cmd, capture_output=True, text=True)
    return (p.stdout or p.stderr).strip()


def read(path, pattern):
    try:
        with open(path) as f:
            m = re.search(pattern, f.read(), re.M)
        return m.group(1).strip() if m else None
    except OSError:
        return None


repo, data, java, rust, baseline, trials, delay, java_flags = sys.argv[1:]
here = os.path.dirname(os.path.abspath(__file__))
lock = os.path.join(here, "Cargo.lock")


def crate(name):
    return read(lock, rf'^name = "{name}"\nversion = "(.*)"')


def git(*args):
    return run("git", "-C", repo, *args)


source, fs, options = (
    run("findmnt", "--noheadings", "--first-only", "--output", column, "--target", data)
    for column in ("SOURCE", "FSTYPE", "OPTIONS")
)
if fs == "tmpfs":
    print(f"warning: {data} is in memory, so syncs cost nothing there", file=sys.stderr)

memory_kb = read("/proc/meminfo", r"^MemTotal:\s*(\d+)")
with_java = {}
if java != "-":
    with_java = {
        "java": run(java, "-version").splitlines()[1],
        "java_flags": java_flags,
        "java_baseline_commit": git("rev-parse", baseline),
    }
json.dump(
    {
        "date": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
        "cpu": read("/proc/cpuinfo", r"^model name\s*:\s*(.*)") or os.uname().machine,
        "cpus": os.cpu_count(),
        "memory_gib": round(int(memory_kb) / 2**20, 1) if memory_kb else None,
        "kernel": " ".join(os.uname()[i] for i in (0, 2, 4)),
        "load_average_at_start": os.getloadavg()[0],
        "data_device": source,
        "data_filesystem": fs,
        "data_mount_options": options,
        "sync_delay_us": int(delay),
        "trials": int(trials),
        **with_java,
        "rustc": run("rustc", "--version"),
        "rust_profile": "release: opt-level 3, no LTO, default codegen units",
        "pmqueue_commit": git("rev-parse", "HEAD"),
        "pmqueue_uncommitted_changes": bool(
            git("status", "--porcelain", "--", "src", "Cargo.toml")
        ),
        "sqlite": json.loads(run(rust, "versions"))["sqlite"],
        "rusqlite": crate("rusqlite"),
        "queue_file": crate("queue-file"),
    },
    sys.stdout,
    indent=2,
)
print()
