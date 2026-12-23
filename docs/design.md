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
  `skip_damaged` goes on after it.
- **A failed sync.** Linux reports a failed sync once and may then treat the
  lost pages as clean, so a second try would succeed without having written
  them. After a failed sync a handle refuses to go on. Opening the queue
  rewrites whatever isn't proven to be on disk, and syncs.

A slot is overwritten only when the commit that freed it is on disk. Otherwise
power loss could bring back a state that needs the old contents.

## Sharing

Each operation takes a lock on the file (`flock`), reads what others have
appended, and appends its own frame. Checking for news costs two or three small
reads. There is no shared memory, and a process that dies leaves nothing to clean
up, because the kernel drops its lock.

Syncs run without the lock. While one thread waits for the disk, others append,
and the next sync covers all of them. The thread that is about to sync also
waits a moment for threads that were part of the last group, at most half as
long as the last sync took and never more than a millisecond.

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

What helped:

- Writing zeros ahead of the log, up to 256 KiB at a time. A sync that also has
  to record a new file size took 105 to 145 µs, one that doesn't 41 to 56 µs.
  With 64 messages per sync this gave about 140,000 to 207,000 pushes per second.
- Growing the file for longer before syncing just to reuse space (256 MiB
  instead of 16). Unsynced batches went from 0.9 to 2.4 million messages per
  second.
- Waiting for the last group before a sync. With syncs that take a millisecond
  longer, 16 threads went from 6,100 to 9,500 pushes per second, and 4 threads
  from 1,850 to 2,750. With this machine's very fast syncs it was neutral, and
  up to 15% slower with 16 threads. Real disks are more like the slow case.
- Counting the waiting consumers, so that a push makes no system call to wake
  nobody.

What didn't, and was taken out again:

- Reserving space with `fallocate`. The first write to reserved space still has
  to be recorded, so syncs were no faster. Only real zeros help.
- `O_DIRECT` and `O_DSYNC` in place of a write and `fdatasync`: no gain.
- A list of waiting threads that wakes exactly the ones whose commit is on disk.
  No better with one thread, and slower with 2 to 16.
- Counting the threads that are in the middle of a commit, to decide how long to
  wait before a sync. Groups stayed incomplete.

## How we know that it works

- The crash tests run the real engine on a simulated disk; the
  [README](../README.md#tests) says how. More than 400,000 random histories
  passed during development.
- To see whether those tests would notice, we put 14 bugs into the engine, one at
  a time, such as leaving out a sync. The crash tests caught 11. One more is
  caught by the tests on damaged files. The other two removed checks that others
  back up.
- Some histories go on after damage to data that was on disk: flipped bits, lost
  sectors, writes that went nowhere or to the wrong place. A program that only
  follows the format works out which commits are damaged and whether anything
  left says so. If so, each lost message must be reported.
- Four fuzz targets (`fuzz/`) search for trouble with coverage as a guide: the
  same histories, damaged files with and without corrected checksums, the
  decoders, and the public API against a model.
- `src/proofs.rs` states what must hold for the encoding. Kani proves it for all
  values, up to a size where there are lengths, but not for CRC-32 itself.
- Real threads, real processes and `kill -9` are tested too. Real power loss
  isn't: for that you need a machine to unplug.

## Known limits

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
