# Benchmarks

These compare pmqueue with the Java implementation that it replaces, and with
two other embedded stores: SQLite with a table used as a queue, and
[queue-file](https://crates.io/crates/queue-file), a Rust port of Square's Tape.

## Running

    ./run.sh [name]

This needs a JDK (21 or later), Rust, Python 3, a C compiler and Linux. It takes
the Java sources from this repository's history, so nothing is downloaded but
crates. The results go to `results/<name>/`:

- `raw.jsonl` has one line per run,
- `env.json` describes the machine, the file system and all versions,
- `summary.md` has the tables. `summarize.py results/<name>` makes them again.

Settings are environment variables:

- `TRIALS` is the number of runs of each case, 5 if not set.
- `BENCH_DIR` is where the queue files go. Choose the disk to measure. A
  directory in memory (tmpfs) makes syncs free and most results meaningless.
- `SYNC_DELAY_US` makes every `fsync` and `fdatasync` take that many
  microseconds longer.
- `ONLY` is a regular expression that picks cases by "scenario durability size
  threads engine", for example `ONLY='^pop1 each'` or `ONLY='1024 .* sqlite'`.
- `BENCH_WORK` and `CARGO_TARGET_DIR` say where the build output goes.

## Durability classes

What a queue promises after a crash decides how fast it can be, so results are
only compared within one class. In the raw data the class is `durability`.

- **Synced per operation** (`each`). Every call is synced to disk before it
  returns. pmqueue uses `Durability::Full` for pushes and acks, SQLite
  `synchronous=FULL` with one transaction per call, queue-file its synced
  writes, and Java `batchThreshold(1)`.
- **Synced per 64 messages** (`batch`). One sync covers 64 messages, which are
  pushed or popped in one call or transaction. The Java queue does this by
  default for offers, but in a weaker way: `offer` returns before the message is
  on disk, so a crash can lose up to 63 messages that were accepted. Its time
  includes `close()`, which writes the rest. It has no batch poll.
- **Not synced** (`none`). Every call hands its data to the operating system. It
  survives a crash of the process, not a loss of power. pmqueue uses
  `Durability::Os`, SQLite `synchronous=OFF`, and queue-file no syncs. Java has
  no such mode.

A claim is never synced, by design: losing one only means that the message is
delivered again. `claim + ack` is listed under the class of the ack.

## What is measured

- `push1`, `pop1`: one message per call. `push64`, `pop64`: 64 per call.
- `claim1`, `claim64`: claim with a lease of 30 seconds, then ack.
- `roundtrip`: a push and then a pop on an empty queue, with latencies.
- `mt-push1`, `mt-pop1`: 1, 4 or 16 threads on one queue. They take work until
  none is left. The clock stops when the first thread finds nothing to do, and
  operations that others have not finished by then are not counted.
- `open5k`, `open200k`: open a queue with that many messages, see whether it is
  empty, close it.

Payloads are random bytes. Each starts with a sequence number, and every run
checks the number, length and order of the messages that come back, and all
bytes of the first and the last.

The engines are set up like this:

- `java` has the default configuration, checksums included, and a heap of
  512 MiB. It repeats each scenario on throwaway queues for a second before the
  run that counts.
- `pmqueue` has the default options, so other processes could use the file at
  the same time. `pmqueue-excl` sets `Options::exclusive(true)`.
- `sqlite` uses the WAL journal, prepared statements and otherwise defaults,
  with one connection per thread. Its automatic checkpoints are part of the
  time. A pop is one `DELETE ... RETURNING`. A batch of pops is a `SELECT` and a
  ranged `DELETE` in one transaction, which was faster than the alternatives we
  tried.
- `queue-file` has its defaults, except that it doesn't overwrite removed
  messages with zeros. It can't be shared between threads. It stores no message
  kinds or timestamps, which the others do. It syncs twice per push, once for
  the message and once for its header, where the others sync once.

All Rust code is built with the ordinary release profile. Each run is a process
of its own with a new file. A queue that is to be read is filled beforehand,
synced, closed and opened again, and is in the page cache. In each trial all
engines run one case back to back, starting with a different engine each time.

## Reading the results

- Look at `data_mount_options` in `env.json`. With `nobarrier`, or a disk that
  ignores flushes, a sync is far cheaper than on hardware that honours it, and
  the differences between engines look different too. `SYNC_DELAY_US` shows what
  happens when syncs are slower. It delays each sync on its own, so it doesn't
  model a disk that handles several at once.
- Tables show the median and the range of the trials. If ranges overlap, treat
  the difference as noise.
- Runs are short, about 0.2 seconds, so that many of them fit in a few minutes.
  Nothing here measures days of use or files larger than memory.

To see how often a program syncs, run it with the shim that adds the delay:

    cc -O2 -shared -fPIC -o /tmp/sync_delay.so sync_delay.c -ldl
    SYNC_DELAY_REPORT=1 LD_PRELOAD=/tmp/sync_delay.so <program>
