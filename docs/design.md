# Design

## What "SQLite for queues" means here

SQLite is a library that turns one file into something an application can depend
on. For a queue we took that to mean:

- **One file and no server.** Opening it is the whole setup. There are no side
  files, so copying the file while nobody uses it copies the queue.
- **A commit is a commit.** By default a call returns when its effect is on
  disk, and a crash at any moment leaves the queue as it was after some commit.
- **Many threads and many processes**, with nothing to coordinate outside the
  file.
- **A message isn't lost because a consumer died.** So there are claims with a
  lease, and acknowledgements. `pop` is there for when that doesn't matter.
- **It doesn't grow forever.** Space is reused without a separate vacuum step.
- **A documented, versioned file format** ([format.md](format.md)).
- **A command line tool**, because a file that you can't look into is hard to
  trust at 3 in the morning.

What we left out, on purpose:

- **A C interface.** It would be useful for other languages, but it needs unsafe
  code and an ABI that has to stay stable. It should be a crate of its own, once
  the Rust API has settled.
- **Several queues in one file.** They would share a lock and a sync. Files are
  cheap.
- **Priorities, scheduled messages, dead letters.** `attempts` and `release` with
  a delay cover the common cases.
- **Windows.** It needs positioned reads and writes and a lock with other rules.

## The log

The file is a log of checksummed frames, one per commit. A push appends the
messages. A pop or an ack appends a few bytes that say so. Nothing is updated in
place, so a commit is one write and one sync, whatever it does. The
Java version also rewrote a header at the start of the file each time, so its
commits touched two places, and nothing kept them in order.

The log is cut into segments that live in slots of equal size. Each segment
begins with a snapshot of the consumer's side: how far it got, and what is
leased. So opening a queue reads the headers of the segments and replays the
last one or a few, however long the queue is. A slot is used again when nothing
in its segment is needed.

Every frame names the frame before it, and its checksum covers its place in the
file. A leftover from an earlier use of the slot therefore never looks like part
of the log.

## Crashes

A frame is there if its checksums hold. On opening, the log is followed until a
frame doesn't fit, and what follows is dropped. That is the usual approach. It
has two well-known holes that are closed here:

- **Damage or an unfinished write?** Both look like a bad checksum. If damage in
  the middle of the log counted as its end, everything after it would vanish
  without a word. So each frame says up to where the log was already on disk when
  it was written. A bad frame before that point can't be an unfinished write. It
  is reported as `Error::Corrupt` when a consumer gets there, and
  `skip_damaged` goes on after it. If a bad frame may have handed out messages,
  they are delivered again, unless something later acknowledges them.
- **A failed sync.** Linux reports a failed sync once and may then treat the
  lost pages as clean, so a second try would succeed without having written
  them. After a failed sync a handle refuses to go on. Opening the queue
  rewrites whatever isn't proven to be on disk, and syncs.

A slot is overwritten only when the commit that freed it is on disk. Otherwise
power loss could bring back a state that needs the old contents.

## Sharing

Each operation takes a lock on the file (`flock`), reads what others have
appended, and appends its own frame. Checking for news costs one small read. There
is no shared memory, and a process that dies leaves nothing to clean up, because
the kernel drops its lock.

Threads that share a handle help each other (`src/commit.rs`):

- **Without syncs**, a thread that finds another one at work stands in line.
  Whoever is at work does what is in line as well, under one lock on the file and
  with one write.
- **With syncs**, all who come while one is running form a crew, and share the
  next one. One of them syncs, and wakes all others with one system call. Before
  that it waits a moment for threads that were part of the last groups, at most
  half as long as the last sync took and never more than a millisecond, and less
  if they didn't come the last few times.
- If syncs take less than a quarter of a millisecond, the one that syncs also does
  the work of the crew, just before. If they take longer, each thread does its
  own first, as above, so that consumers see a new message at once.

Syncs run without the lock on the file. Processes share the file but not their
syncs.

`Options::exclusive` holds the lock all the time, which saves a few system calls
per operation.

## Decisions about durability

- Full durability is the default. A faster default would surprise people at the
  worst time.
- A claim isn't synced. Losing one means that a message is delivered again,
  which at-least-once delivery allows anyway.
- Pushes and acknowledgements have separate levels, because losing an
  acknowledgement is so much less bad than losing a message.
- On macOS a sync is `F_FULLFSYNC`, which reaches the medium, and is slow.

## What we tried for speed

Everything here was measured on the machine described in
[the benchmark results](../benchmarks/results). Numbers are for messages of
1 KiB.

What helped in the first version:

- Writing zeros ahead of the log, up to 256 KiB at a time. A sync that also has
  to record a new file size took 105 to 145 µs, one that doesn't 41 to 56 µs.
  With 64 messages per sync this gave about 140,000 to 207,000 pushes per second.
- Growing the file for longer before syncing just to reuse space (256 MiB
  instead of 16). Unsynced batches went from 0.9 to 2.4 million messages per
  second.
- Waiting for the last group before a sync. With syncs that take a millisecond
  longer, 16 threads went from 6,100 to 9,500 pushes per second, and 4 threads
  from 1,850 to 2,750.
- Counting the waiting consumers, so that a push makes no system call to wake
  nobody.

What helped after that, compared with `ab.sh`. The ratio is the median of pairs
of runs, with the lowest and the highest in brackets:

| 1 KiB messages | threads | normal syncs | syncs 1 ms slower | not synced |
| --- | ---: | ---: | ---: | ---: |
| push | 1 | 1.04 (0.82 to 1.34) | 1.04 (0.99 to 1.06) | 1.09 (1.07 to 1.53) |
| push | 4 | 0.98 (0.76 to 1.10) | 1.02 (0.98 to 1.06) | 1.61 (1.54 to 1.81) |
| push | 16 | 1.24 (1.08 to 1.38) | 1.11 (1.00 to 1.22) | 1.30 (1.20 to 1.43) |
| pop | 1 | 0.99 (0.68 to 1.22) | 1.02 (0.90 to 1.15) | 1.09 (1.05 to 1.16) |
| pop | 4 | 0.97 (0.79 to 1.12) | 1.01 (0.95 to 1.13) | 2.77 (2.39 to 3.04) |
| pop | 16 | 1.45 (1.37 to 1.61) | 1.11 (1.02 to 1.26) | 2.31 (2.16 to 2.41) |

With 1 and 4 threads that sync, the difference is noise. This comes from:

- **Standing in line** instead of waiting for a lock. This is all of the gain
  with several threads and no syncs. It is still a queue with one end, so 4 threads
  together are slower than one alone: 242,000 pushes per second, not 575,000.
- **Crews** that are woken with one system call. Waking 15 threads one by one
  took 108 µs of the 370 µs that a round took.
- **One read less per operation**, and a message that is popped right after its
  push comes from memory. That is the 5 to 10% with one thread and no syncs. The
  CPU work outside of the kernel became more, though: a call takes about 50 ns
  longer than before, because of the line and the crews.
- **Reading little at first** when another handle has added something. A push
  through one handle and a pop through another took 21 µs without the kernel, and
  now takes 0.9 µs. With real files and syncs, most of the time goes elsewhere: 4
  producer and 4 consumer processes got 7% faster (1.00 to 1.16).

What didn't, and was taken out again:

- Reserving space with `fallocate`. The first write to reserved space still has
  to be recorded, so syncs were no faster. Only real zeros help.
- `O_DIRECT` and `O_DSYNC` in place of a write and `fdatasync`: no gain.
- A list of waiting threads that wakes exactly the ones whose commit is on disk.
  No better with one thread, and slower with 2 to 16.
- Counting the threads that are in the middle of a commit, to decide how long to
  wait before a sync. Groups stayed incomplete.
- Waking a crew like a tree, where each thread wakes two others: 4 threads went
  from 22,000 to 14,000 pushes per second. Waking them one by one gave 5 to 18%
  more than the first version with 16 threads, but one call for all gives more.
- Crews that don't wait for others. They split into one of 1 and one of 15, which
  take turns: 5,800 instead of 10,000 pushes per second with slow syncs.
- Letting one thread do all work even if syncs are slow. The throughput was the
  same, but messages reached consumers later: with 1,000 jobs per second and syncs
  that take a millisecond longer, the median went from 0.19 to 0.39 ms, and the
  99th percentile from 0.4 to 2 ms.
- Threads that wait without sleeping for longer than 2,000 rounds, or for much
  less. Both made 16 threads slower, since they are more than there are CPUs.

## How we know that it works

No single method covers everything, so this says what each one does and doesn't.

**Proved for all values, with [Kani](https://model-checking.github.io/kani/)**
(`src/proofs.rs`, 16 proofs, run by CI). They are about the encoding, not about
the engine:

- Superblocks, segment headers, frame headers and each kind of operation decode to
  what was encoded, for every value of every field. For messages this is proved
  with 3 bytes of payload, and any other length is only tested.
- Decoding any bytes doesn't panic, and what comes out can be relied on: lengths
  don't overflow, and a record lies inside its section. This is for sections of up
  to 48 bytes of operations and 96 bytes of messages.
- The proofs put a simple checksum in place of CRC-32. That CRC-32 itself is right
  is not proved, but a test pins its values.

**Every case, up to a size.** Within these bounds nothing is left to chance:

- `src/exhaustive_tests.rs` runs the engine on a simulated disk through every
  sequence of up to 3 operations out of 9 kinds, on a new file, on one with free
  space and on a crowded one, and with two handles. It crashes at every write and
  sync, with nothing or a part of the write done, and lets the power fail with
  every mix of old and new sectors. If there are more than 512 mixes, it takes
  those where only one sector is old or only one is new. There are also histories
  with a second crash while the queue is opened.
- `src/loom_tests.rs` runs 2 or 3 threads with one or two calls each in every order
  that they can run in, with up to 2 to 4 preemptions, using
  [loom](https://docs.rs/loom). This finds lost wake-ups, and calls that return
  before their message is on disk. More threads, more calls and the timeouts are
  outside of it.

**Random cases.** These go much further, but prove nothing:

- `src/crash_tests.rs` runs random histories with several handles on the simulated
  disk. Processes die, the power fails, reads, writes and syncs return errors, the
  disk is full, and clocks jump or differ. Some histories go on after damage to
  data that was on disk: flipped bits, lost sectors, writes that went nowhere or
  to the wrong place. A program that only follows the format works out which
  commits are damaged and whether anything left says so. If so, each lost message
  must be reported. More than 500,000 histories passed on the final code.
- Four fuzz targets (`fuzz/`) search with coverage as a guide: the same histories,
  damaged files with and without corrected checksums, the decoders, and the public
  API against a model.
- `tests/` has real threads, real processes and `kill -9`. One test records when
  each call of 8 threads began and ended, and checks that the calls can have taken
  effect one after the other (linearizability).

**Tests of the tests.** We put more than 20 bugs into the engine and the thread
code, one at a time, such as leaving out a sync or a wake-up. Those that can do
harm were noticed by at least one of the above. A tool that changes the code at
random (`cargo-mutants`) made 881 changes that compile, before the thread code was
written. The tests noticed 755. Most of the others only make something slower or
remove a check that another one backs up, and new tests cover the rest.

**Not tested:** real power loss. For that you need a machine to unplug.

All of this found 11 bugs in the first version, which are fixed. In 9 of them a
damaged or crafted file made messages disappear without an error, or made two
handles disagree. After two power cuts while a file was being created, it could
not be opened again. And `stats` counted too much reusable space after `shrink`.
In ordinary crashes nothing was found.

## Known limits

- **After damage, messages can come twice.** If a damaged frame may have handed out
  a message, it is delivered again, even if it had been popped or acknowledged.
- **The last commit has no witness.** If the very last frame is damaged later, it
  looks like an unfinished write, and is dropped without an error. The same goes
  for all commits since the last sync in a queue that uses only
  `Durability::Os`, so a queue that is never synced can lose its end to damage
  silently.
- **Disks have to be honest.** If a disk says that a sync is done and it isn't,
  no software on top can help. A write that is cut short by power loss must also
  leave neighbouring sectors alone, which SQLite calls powersafe overwrite.
- **A full disk** can make it impossible to take messages one by one, since that
  needs a little space too. Large batches need far less. Better, set
  `Options::max_size`.
- **`max_size` counts whole segments**, and acknowledgements may exceed it by a
  segment or two.
- **Message ids can repeat** after power loss, if the messages that had them were
  pushed with `Durability::Os` and were lost.
- **Many leases cost space.** Each segment's snapshot has 40 bytes for every
  message in flight.
- **With `Durability::Os`** the file may grow by about 16 MiB before freed space
  is used again, because that needs a sync.
- **Consumers in other processes** notice a new message within 10 ms, not at
  once. In the same process it is immediate.
- **Local file systems only**, and an open queue can't be used across `fork`.
