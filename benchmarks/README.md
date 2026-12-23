# Benchmarks

These compare pmqueue with the Java implementation that it replaces, and with
two other embedded stores: SQLite with a table used as a queue, and
[queue-file](https://crates.io/crates/queue-file), a Rust port of Square's Tape.

There are four programs:

- `run.sh` times single operations on all engines. Most of this page is about it.
- `macro.sh` runs [whole applications](#whole-applications) on pmqueue and SQLite.
- `benches/micro.rs` measures the [CPU cost](#cpu-cost) of pmqueue without the
  kernel.
- `ab.sh` [compares two versions](#comparing-two-versions) of pmqueue.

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

## Whole applications

    ./macro.sh [name]

This takes about 6 minutes, or half a minute with `QUICK=1`. It needs no JDK. The
results go to `results/<name>/`, with the same three files as above, but
`macro_summary.py` makes the tables. `TRIALS` (3 if not set), `BENCH_DIR`,
`SYNC_DELAY_US`, `ONLY`, `BENCH_WORK` and `CARGO_TARGET_DIR` work as above.
`ENGINES` is `"pmqueue sqlite"` and can also have `pmqueue-excl`, which skips the
cases with several processes.

- `processes`: 1 or 4 producers and as many consumers, each a process of its own,
  on one file. Consumers claim, then ack. Producers push as fast as they can for
  a second, and the clock stops at the last ack. That gives the throughput.
  Where producers are faster than consumers, messages pile up, and then the
  latency only shows how long the pile was.
- `processes@500`: the same with 500 messages per second from all producers
  together. This one is for latency, from when a message was due to when a
  consumer has it.
- `jobs@200` and others: that many jobs arrive per second, and 8 worker threads
  claim them, sleep for 1 ms and ack. Arrivals don't wait for the queue: latency
  counts from when a job was due, even if the push before it was slow. SQLite
  can't keep up with the highest rate on our machine, and `late_ms` shows how far
  it fell behind.
- `sustained`: 4 threads that each push a message and pop one, for 20 seconds, on
  top of 100,000 messages. Sizes are 64 B to 16 KiB, as many between 64 and 128 B
  as between 8 and 16 KiB, and the same in every run. It shows the rate in each
  second, and the size of the file next to that of the messages in it. It runs
  once synced and once not, in separate tables.
- `kill`: a process with 4 threads that push, claim and ack gets `SIGKILL`, 5
  times on the same file, with 50,000 messages in the queue. Measured is the time
  to open the queue and claim a message.

With `SYNC_DELAY_US` of 200 or more the fixed rates are lower, because SQLite
could not keep up with any of them otherwise. Times are taken with the wall clock, which all
processes share. A thread that sleeps until a message is due wakes up a little
late, usually by less than 0.1 ms, which is part of the latency for every engine.
Percentiles are exact to 1%.

Every run checks what comes back, and fails if something is wrong:

- All bytes of each message are right, and the messages of one producer reach
  each consumer in order.
- Every message came exactly once. This compares the count and a sum of hashes.
- After a kill, no message whose push had returned is missing, and none whose ack
  had returned is back. The process reports each step through a pipe once it is
  done. For each thread and kill, one push and one ack may have happened without
  a report.

For SQLite, `processes`, `jobs` and `kill` use a table with a lease deadline and
an attempt count, and a partial index on the deadline. A claim is one
`UPDATE ... RETURNING`, an ack one `DELETE` that checks the attempt. Claims are
not synced (`synchronous=NORMAL`), acks and pushes are, as in pmqueue. That was
faster than syncing claims too, and an index over all rows was no better. Waiting
threads are woken by a push in the same process. Other processes look again after
0.5 ms, then at longer intervals up to 10 ms, which is what pmqueue does. Each
thread has a connection of its own, with a busy timeout. SQLite's way of waiting
for a lock lets a thread starve for seconds under load, and that is in the
results.

## CPU cost

    RUSTFLAGS="--cfg pmqueue_internals" cargo bench --bench micro

This takes about a minute. It runs the engine on a file in memory whose syncs do
nothing, so there are no system calls apart from the clock. Everything else is as
in real use, but reads and writes of the file also take a lock in memory. The
inside of the crate is only visible with that flag. Without it the program
compiles, but does nothing.

- `codec`: frame headers, batches of 64 messages, lists of leases.
- `exclusive` and `shared`: push, pop, claim and ack, alone and 64 at a time, with
  64 B and 1 KiB. A push or a pop alone is timed over up to 1,024 messages, and
  what fills or drains the queue in between isn't. `push-pop` does both in turn.
  All of these use `Durability::Os`.
- `synced`: `push-pop` with `Durability::Full`, which adds the cost of sharing
  syncs between threads.
- `two-handles`: `push-pop` with one handle that pushes and one that pops, as two
  processes would, and a handle that catches up on 1,000 commits.
- `open`: open a queue with 10,000 messages, or with 10,000 leases.

A time is for one call, or for one pair of calls, so for all 64 messages of a
batch. Criterion can compare with an earlier run:

    ... cargo bench --bench micro -- --save-baseline before
    ... cargo bench --bench micro -- --baseline before

The two runs are minutes apart, so this needs a quiet machine. The queue goes
through about 16 MiB of memory before it reuses space, so other programs that
fill the CPU's cache slow it down.

## Comparing two versions

    ./ab.sh <A> <B>

A and B are git revisions, or directories with a checkout, whose uncommitted
changes then count. Both are built with the benchmark sources next to the script,
so only pmqueue differs. For every case it runs A and B back to back, in the
order A B, B A, A B and so on, and it prints for each case:

- the median of each side, with the range in brackets,
- the median ratio of two runs that were neighbours, with the lowest and highest,
- how many times B was better.

If B is better in about half of the pairs, there is no difference to see. 9 or 10
of 10 still happen by chance in about 1 of 100 rows, and 0 or 1 as often, so
repeat a surprising result with `ONLY` and more `TRIALS`. Give the same version
twice to learn how much noise there is. On our machine, while others used it too,
most ratios were then between 0.9 and 1.1, and some 99th percentiles far outside.

`TRIALS` is 10 if not set. `ONLY` picks cases from both `run.sh` and `macro.sh`,
for the engines `pmqueue` and `pmqueue-excl`. The default is a selection of about
25 cases with 1 KiB, which takes about 3 minutes. `ONLY=.` is everything. The
cases from `macro.sh` run as they do there with `QUICK=1`, unless `QUICK` is set to
nothing. Raw results are in `ab-last.jsonl` in `BENCH_WORK`. For example:

    TRIALS=20 ONLY='^push1 none .* pmqueue$' ./ab.sh main my-branch
    SYNC_DELAY_US=1000 ONLY='^(mt-|jobs)' ./ab.sh main ../other-checkout

## Reading the results

- Look at `data_mount_options` in `env.json`. With `nobarrier`, or a disk that
  ignores flushes, a sync is far cheaper than on hardware that honours it, and
  the differences between engines look different too. `SYNC_DELAY_US` shows what
  happens when syncs are slower. It delays each sync on its own, so it doesn't
  model a disk that handles several at once.
- Tables show the median and the range of the trials. If ranges overlap, treat
  the difference as noise.
- Runs of `run.sh` are short, about 0.2 seconds, so that many of them fit in a few
  minutes. Nothing here measures days of use or files larger than memory.

To see how often a program syncs, run it with the shim that adds the delay:

    cc -O2 -shared -fPIC -o /tmp/sync_delay.so sync_delay.c -ldl
    SYNC_DELAY_REPORT=1 LD_PRELOAD=/tmp/sync_delay.so <program>
