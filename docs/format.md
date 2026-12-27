# File format, version 1

All integers are little-endian. Checksums are CRC-32 (IEEE, as in zlib), stored
as 32 bits. Everything here is implemented in `src/format.rs`, and a test there
pins the layout. Reserved bytes are written as 0 and ignored when read.

## Overview

```
+------------+-----------+-----------+-----------+----
| superblock |  slot 0   |  slot 1   |  slot 2   | ...
| 4096 bytes |           |           |           |
+------------+-----------+-----------+-----------+----
```

The file is an append-only log, cut into *segments*. A segment lives in one slot,
or in several consecutive ones if it has to hold a large commit. Slots all have
the segment size given in the superblock, 1 MiB by default. Slot `n` starts at
byte `4096 + n * segment_size`. The last slot may be cut short by the end of the
file; what is missing reads as zeros.

Segments have sequence numbers 1, 2, 3 and so on. A slot is used again when the
segment in it is no longer needed, so the order of slots says nothing about the
order of segments.

## Superblock

Written once, when the file is created, and never changed.

| offset | size | field |
| ---: | ---: | --- |
| 0 | 8 | `PMQUEUE` and a zero byte |
| 8 | 4 | format version, 1 |
| 12 | 4 | segment size: a multiple of 4096, at most 2^30 |
| 16 | 8 | random number that identifies the file (`uuid`) |
| 24 | 36 | reserved |
| 60 | 4 | checksum of bytes 0 to 59 |

A reader must refuse versions that it doesn't know.

## Segment

A segment starts with a header of 64 bytes, followed by frames.

| offset | size | field |
| ---: | ---: | --- |
| 0 | 4 | checksum of bytes 4 to 63 |
| 4 | 4 | `SEGM` |
| 8 | 8 | `uuid` from the superblock |
| 16 | 8 | sequence number |
| 24 | 4 | slot number |
| 28 | 4 | number of slots |
| 32 | 8 | `check_from`: segments before this one were on disk when the header was written |
| 40 | 4 | `link`: checksum of the END frame that points here, 0 in segment 1 |
| 44 | 4 | reserved |
| 48 | 8 | id of the first message pushed after the segment was started |
| 56 | 8 | reserved |

The segment's *key* is the checksum of these 24 bytes: `uuid` (8), sequence
number (8), slot number (4), `link` (4). It is not stored.

The first frame is a SNAPSHOT. The last one is an END, unless the segment is the
newest one.

## Frame

A frame is one commit. It is there completely or not at all. Frames start at
multiples of 8 bytes, with zeros in between where needed. A writer puts 8 zero
bytes after each frame but an END, in the same write.

| offset | size | field |
| ---: | ---: | --- |
| 0 | 4 | checksum, see below |
| 4 | 4 | `prev`: checksum field of the frame before, or the segment's key for the first |
| 8 | 4 | `salt`: random number of the handle that wrote it |
| 12 | 4 | `synced`: everything in this segment before this offset was on disk when the frame was written, 0 if unknown |
| 16 | 4 | length of the body |
| 20 | 4 | length of the control section |
| 24 | 8 | id of the first message in the frame, or of the next one to come |
| 32 | 4 | number of messages |
| 36 | 4 | checksum of the body |
| 40 | 6 | time of the commit, milliseconds since 1970 |
| 46 | 2 | flags: 1 SNAPSHOT, 2 END, 4 TIMES |

The checksum in the header covers 56 bytes: the segment's key (4), the offset of
the frame in the segment (8), and bytes 4 to 47 of the header. If the result is
0, 1 is stored. So a frame is only valid in the segment and at the place that it
was written for.

A frame belongs to the log if both checksums hold and `prev` fits. The log ends
at the first one that doesn't.

The body is the control section, then the messages.

### Messages

| size | field |
| ---: | --- |
| 4 | length of the payload |
| 4 | kind |
| 8 | time in milliseconds since 1970, only with the TIMES flag |
| any | payload |

Messages follow each other without gaps. Their ids count up from the id in the
header. Without the TIMES flag, all have the time of the frame.

### Control section

A sequence of operations, applied in order before the frame's messages are added.

| tag | operation | fields after the tag byte |
| ---: | --- | --- |
| 1 | CURSOR | segment (8), offset of a frame (8), offset in its message section (4), id (8) |
| 2 | LEASE | count (4), then for each: id (8), segment (8), offset of the frame (8), offset in its message section (4), attempts (4), deadline (8) |
| 3 | ACK | count (4), then an id (8) for each |
| 4 | NEXT | sequence number (8), slot (4), number of slots (4) of the segment that follows |

- CURSOR says where the next message is that has not been delivered yet. A pop is
  two of them, for the place before it and the place after it.
- If a frame has two, the first says where the writer had the cursor before. A
  reader that has it elsewhere has not seen what the writer saw, so there is damage
  between them. The first version of pmqueue (19c4c99) only writes the second, and
  takes both for two moves, which ends in the same place.
- LEASE creates or replaces the leases of messages that were delivered and not
  acknowledged. The deadline is in milliseconds since 1970.
- ACK removes leases, and with them the messages.
- NEXT is in every END frame and nowhere else.

A SNAPSHOT frame has one CURSOR, and one LEASE with all leases if there are any.
It restates what the log before it adds up to, so that reading can start there.

If no message is waiting when a frame is applied, the cursor moves past the
frames before it. It also moves to a new segment when one is started then.

## Which slots are free

A segment is needed as long as it is the newest one, holds a message that is
leased, or holds one that the cursor has not passed. Segments without messages
are not needed once the next one has its SNAPSHOT. A slot may be overwritten only
after the frame that made its segment unnecessary is known to be on disk.

## Locking

Whoever reads or writes holds an exclusive `flock` on the file. Syncs happen
outside the lock.
