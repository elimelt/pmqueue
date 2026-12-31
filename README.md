# pmqueue

An embedded, durable message queue in a single file. Like SQLite, but for
queues: a library, not a server.

```rust,no_run
use std::time::Duration;
use pmqueue::Queue;

fn main() -> pmqueue::Result<()> {
    let queue = Queue::open("jobs.pmq")?;
    queue.push("resize 42.png")?; // on disk when this returns

    // Borrow a message. If we crash before `ack`, somebody else gets it.
    if let Some(job) = queue.claim(Duration::from_secs(30))? {
        println!("{}", String::from_utf8_lossy(&job));
        job.ack()?;
    }
    Ok(())
}
```

- **One file.** No server, no side files, no setup.
- **Safe to crash.** After a crash or power loss the queue opens with what was
  committed, in order. Everything on disk has a checksum, and damage is reported
  rather than handed out.
- **Threads and processes.** Share a `Queue` between threads, or open the file
  from several processes.
- **At least once or at most once.** `claim` and `ack`, or just `pop`.
- **Bounded space.** Room is reused as messages are acknowledged.
- **Fast.** One write and one sync per commit, and commits from several threads
  share syncs. See [Benchmarks](#benchmarks).
- **Small.** One dependency (`crc32fast`), and no unsafe code of its own.

It runs on Linux and macOS and needs Rust 1.89. It isn't on crates.io yet:

```toml
[dependencies]
pmqueue = { git = "https://github.com/elimelt/pmqueue" }
```

This is a new file format and a young implementation. It is tested hard (see
[Tests](#tests)), but it has no years of use behind it.

## Using it

### Durability

| level | when a call returns | survives a killed process | survives power loss |
| --- | --- | --- | --- |
| `Durability::Full` (default) | synced to disk | yes | yes |
| `Durability::Os` | given to the operating system | yes | up to the last sync |

Neither level can corrupt the queue. They differ only in how much of the end can
be missing after power loss.

Syncs are what costs time, so there are three ways to need fewer of them:

```rust,no_run
use pmqueue::{Durability, Options, Queue};

fn main() -> pmqueue::Result<()> {
    // 1. Put many messages under one sync.
    let queue = Queue::open("jobs.pmq")?;
    queue.push_batch(["a", "b", "c"])?;
    let messages = queue.pop_batch(100)?;

    // 2. Use one queue from many threads. Their syncs are shared.

    // 3. Don't sync acknowledgements. Power loss may then bring back messages
    //    that were done, but it never loses one.
    let queue = Options::new().ack_durability(Durability::Os).open("jobs.pmq")?;
    Ok(())
}
```

### Delivery

`claim` hands out a message for a limited time. `ack` removes it. Without an ack
it is delivered again when the lease runs out, when you call `release`, or when
the `Delivery` is dropped. `attempts` counts the deliveries, so you can decide
when to give up on a message. Handlers must cope with seeing one twice.

`pop` removes the message as it hands it out. If you crash after that, it is
gone.

Order is first in, first out. Messages that come back go first.

`claim_timeout` and `pop_timeout` wait for a message. The
[worker example](examples/worker.rs) shows retries with a delay.

### Command line

`cargo install --git https://github.com/elimelt/pmqueue pmqueue` gives you a small
tool for scripts and for looking inside a queue:

```text
$ pmqueue push jobs.pmq hello world
$ pmqueue pop jobs.pmq
hello
$ pmqueue stats jobs.pmq
```

Also `verify`, `skip-damaged`, `shrink` and `import`. See `pmqueue --help`.

### Good to know

- Keep the file on a local file system. Locks and syncs on network file systems
  can't be trusted.
- One file is one queue. For several, use several files.
- Set `Options::max_size` if a queue could fill the disk.
- `Options::exclusive(true)` saves some system calls if a single process has the
  file to itself.
- Don't use an open `Queue` in a child after `fork`. Open it again there.

[docs/design.md](docs/design.md) has the reasoning and all known limits, and
[docs/format.md](docs/format.md) describes the file.

## Benchmarks

Before and after, on the same machine: 4 virtual CPUs, ext4 on a virtual disk,
medians of 5 runs, messages of 1 KiB. All of these are synced to disk.

| 1 KiB messages per second | Java | pmqueue | | SQLite |
| --- | ---: | ---: | ---: | ---: |
| push, 1 thread | 5,820 | 12,900 | 2.2x | 7,470 |
| pop, 1 thread | 7,970 | 17,200 | 2.2x | 7,570 |
| push, 4 threads | 3,700 | 22,300 | 6.0x | 6,970 |
| pop, 4 threads | 5,350 | 26,400 | 4.9x | 7,500 |
| push, 16 threads | 3,490 | 44,400 | 12.7x | 7,050 |
| pop, 16 threads | 3,720 | 64,700 | 17.4x | 6,960 |
| push, 64 per sync | 122,000 | 221,000 | 1.8x | 101,000 |
| pop, 64 per sync | no such call | 676,000 |  | 93,900 |

That machine's file system is mounted with `nobarrier`, so a sync doesn't wait
for the disk to empty its cache and takes only about 50 µs. Most real disks are
slower. This is the same with every sync made one millisecond longer:

| 1 KiB messages per second | Java | pmqueue | | SQLite |
| --- | ---: | ---: | ---: | ---: |
| push, 1 thread | 694 | 728 | 1.0x | 629 |
| pop, 1 thread | 677 | 737 | 1.1x | 629 |
| push, 4 threads | 599 | 2,600 | 4.3x | 629 |
| pop, 4 threads | 609 | 2,700 | 4.4x | 625 |
| push, 16 threads | 604 | 9,330 | 15.4x | 594 |
| pop, 16 threads | 622 | 9,390 | 15.1x | 624 |
| push, 64 per sync | 36,000 | 40,400 | 1.1x | 33,600 |
| pop, 64 per sync | no such call | 45,400 |  | 33,200 |

- **One thread, one sync per message:** both versions wait for the disk most of
  the time, and no design gets around that. The slower the disk, the smaller the
  gain.
- **Several threads:** this is where the design pays, because their commits share
  syncs. In the Java version every message waits for its own.
- **64 per sync:** the two don't promise the same. `push_batch` returns when the
  messages are on disk. Java's `offer` returns before, and a crash can lose up to
  63 messages that it accepted.
- **Without syncs** (`Durability::Os`): 575,000 single pushes per second,
  1,040,000 with exclusive access, and 2,690,000 in batches of 64. Java has no
  such mode, so there is nothing to compare this with. SQLite with
  `synchronous=OFF` does 119,000 and 444,000. Threads don't help here, since they
  have to take turns: 4 of them get 237,000 pushes per second.
- **Opening** a queue with 200,000 messages takes 0.36 ms instead of 4.0 ms.

In [whole applications](benchmarks/README.md#whole-applications) it matters more how
long a message is under way. With 400 synced jobs per second and 8 workers, a
worker has a job after 0.21 ms in the median and 0.42 ms at the 99th percentile,
against 0.69 ms and 12.5 ms with SQLite. After `kill -9` a process opens the queue
and has its next message in 1.3 ms. See the results with
[normal](benchmarks/results/2026-12-linux-vm-macro/summary.md) and
[slower](benchmarks/results/2026-12-linux-vm-macro-1ms-sync/summary.md) syncs.

SQLite is used here as people use it for queues, a table in WAL mode with
`synchronous=FULL`. For other sizes, the spread between runs, the
[queue-file](https://crates.io/crates/queue-file) crate (a little faster at
popping small messages in some cases) and how it was measured, see
[benchmarks](benchmarks/README.md) and
[all results](benchmarks/results/2026-12-linux-vm/summary.md). The numbers to
trust are the ones from your own disk: `benchmarks/run.sh`.

## Coming from the Java version

Up to [`db0e464`](https://github.com/elimelt/pmqueue/tree/db0e464) this was a
Java library. That code stays in the history, but isn't developed further. The
Rust version is a new library with the same purpose, not a drop-in replacement:
there are no Java bindings.

**Files.** The format is different, and the Rust version doesn't open old files
by accident: you get `Error::LegacyJavaFile`. Close the Java queue, then copy
its messages, with their types and timestamps, into a new file:

```text
pmqueue import old.dat new.pmq
```

or use `pmqueue::legacy::import`. The old file isn't changed. The Java version
can't read new files.

**API.**

| Java | Rust |
| --- | --- |
| `QueueFactory.createQueue(path)` | `Queue::open(path)` |
| `offer(new Message(data, type))` | `push(NewMessage::new(&data).kind(type))` |
| `poll()` | `pop()`, or `claim()` and `ack()` |
| `getMessageType()`, `getTimestamp()` | `kind()`, `pushed_at()` |
| `QueueConfig` batch settings, `createHighThroughputQueue` | `push_batch`, or `Durability::Os` |
| `maxFileSize`, and `offer` returning `false` | `Options::max_size`, and `Error::Full` |

**Behaviour.**

- `push` returns when the message is on disk. The Java version kept up to 63
  accepted messages in memory by default, and a crash lost them.
- Space is reused. In the Java version the file only grew, and at 1 GiB the
  queue stopped accepting messages, even if it was empty.
- Several processes can use one file. The Java version didn't lock it.
- Messages can be acknowledged after they are handled.

## Tests

```text
cargo test                                             # everything, a minute or two
PROPTEST_CASES=100000 cargo test --release --lib       # many more crashes
MORE_OPERATIONS=1 cargo test --release --lib exhaustive_tests
RUSTFLAGS="--cfg loom" cargo test --release --lib loom_tests
cargo +nightly fuzz run crashes                        # or open, decode, model
cargo kani --lib -Z stubbing                           # proofs, see src/proofs.rs
```

The core of it is a simulated disk. The real engine runs on it, and at any point a
process dies, the power goes, a read, write or sync fails, or the disk is full. A
power cut keeps any subset of the sectors that weren't synced. After each crash the
queue must hold exactly what it promised.

- **Proved** for all values, with Kani: the encoding of headers and operations.
- **Every case, up to a size:** all sequences of up to 3 operations with every
  crash in them, and every order in which 2 or 3 threads can run.
- **Random cases:** hundreds of thousands of longer histories, also with damage to
  data that was on disk, where every message that is lost must be reported. Four
  fuzz targets do the same with coverage as a guide.
- **Real threads, real processes and `kill -9`**, and files written by the Java
  version.

All of this runs on every pull request.
[docs/design.md](docs/design.md#how-we-know-that-it-works) says exactly what each
of these covers and what it doesn't. In short: the engine as a whole isn't proved,
and nobody has pulled a plug.

## License

[MIT](LICENSE)
