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

`cargo install --git https://github.com/elimelt/pmqueue` gives you a small tool
for scripts and for looking inside a queue:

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
| push, 1 thread | 6,020 | 12,400 | 2.1x | 6,370 |
| pop, 1 thread | 7,380 | 15,500 | 2.1x | 8,240 |
| push, 4 threads | 2,990 | 22,500 | 7.5x | 8,150 |
| pop, 4 threads | 4,650 | 29,800 | 6.4x | 7,450 |
| push, 16 threads | 2,820 | 39,900 | 14.1x | 7,090 |
| pop, 16 threads | 4,280 | 49,500 | 11.6x | 7,430 |
| push, 64 per sync | 127,000 | 208,000 | 1.6x | 111,000 |
| pop, 64 per sync | no such call | 634,000 |  | 105,000 |

That machine's file system is mounted with `nobarrier`, so a sync doesn't wait
for the disk to empty its cache and takes only about 50 µs. Most real disks are
slower. This is the same with every sync made one millisecond longer:

| 1 KiB messages per second | Java | pmqueue | | SQLite |
| --- | ---: | ---: | ---: | ---: |
| push, 1 thread | 652 | 732 | 1.1x | 628 |
| pop, 1 thread | 656 | 716 | 1.1x | 635 |
| push, 4 threads | 621 | 2,610 | 4.2x | 634 |
| pop, 4 threads | 626 | 2,600 | 4.2x | 628 |
| push, 16 threads | 611 | 8,290 | 13.6x | 642 |
| pop, 16 threads | 622 | 8,430 | 13.6x | 622 |
| push, 64 per sync | 35,300 | 41,700 | 1.2x | 31,800 |
| pop, 64 per sync | no such call | 44,100 |  | 32,600 |

- **One thread, one sync per message:** both versions wait for the disk most of
  the time, and no design gets around that. The slower the disk, the smaller the
  gain.
- **Several threads:** this is where the design pays, because their commits share
  syncs. In the Java version every message waits for its own.
- **64 per sync:** the two don't promise the same. `push_batch` returns when the
  messages are on disk. Java's `offer` returns before, and a crash can lose up to
  63 messages that it accepted.
- **Without syncs** (`Durability::Os`): 620,000 single pushes per second,
  1,300,000 with exclusive access, and 2,800,000 in batches of 64. Java has no
  such mode, so there is nothing to compare this with. SQLite with
  `synchronous=OFF` does 132,000 and 486,000.
- **Opening** a queue with 200,000 messages takes 0.35 ms instead of 3.9 ms.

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
cargo +nightly fuzz run crashes                        # or open, decode, model
cargo kani --lib -Z stubbing                           # proofs, see src/proofs.rs
```

The core of it is a simulated disk (`src/crash_tests.rs`). It runs random
histories with several handles, and at random points it kills a process, cuts
the power, fails a read, write or sync, or fills the disk. A power cut keeps any
subset of the sectors that weren't synced. After each crash the queue must hold
exactly what it promised. In some histories, data that was on disk is damaged,
and every message that is lost must be reported. With `cargo fuzz`, coverage
guides the choice of histories. On top of that there are tests with real threads and
killed processes, a comparison with a simple model, damage to any byte of a
file, and files written by the Java version.

## License

[MIT](LICENSE)
