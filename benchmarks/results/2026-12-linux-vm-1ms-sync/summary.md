# Benchmark results

Intel(R) Xeon(R) Processor @ 2.10GHz, 4 CPUs, Linux 6.18.44-fc-v4990 x86_64. The queue files are on ext4 (rw,relatime,discard,nobarrier,no_prefetch_block_bitmaps,resv_strict,resuid=65534,resgid=65534). Java: OpenJDK Runtime Environment (build 21.0.13.1+2-1-24.04.1-Ubuntu). rustc 1.97.0 (2d8144b78 2026-07-07). SQLite 3.55.0. queue-file 2.0.0. pmqueue at ac02932, Java baseline at db0e464. Trials: 5.

**Every fsync and fdatasync was made 1,000 µs slower, for all engines.**

**The file system is mounted with `nobarrier`: a sync writes the data to the disk but does not flush the disk's own cache, so syncs are cheaper here than on most machines, and may not survive a loss of power.**

Each cell is the median of the trials, with the lowest and highest in brackets. `README.md` says what the durability classes mean.

## Synced per operation, one thread

Messages per second, or pairs of push and pop per second. Every call is on disk before it returns. A claim itself is not synced, its ack is.

| operation | payload | java | pmqueue | pmqueue-excl | sqlite | queue-file | pmqueue vs java | pmqueue-excl vs java |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| push | 1,024 B | 652 (628–702) | 732 (656–794) | 770 (696–787) | 628 (598–685) | 351 (344–375) | 1.12x | 1.18x |
| pop | 1,024 B | 656 (641–770) | 716 (686–752) | 723 (703–750) | 635 (589–674) | 728 (714–736) | 1.09x | 1.10x |
| push + pop | 1,024 B | 323 (300–326) | 360 (354–368) | 368 (347–383) | 317 (309–327) | 136 (133–150) | 1.11x | 1.14x |
| claim + ack | 1,024 B |  | 724 (702–761) | 732 (716–758) |  |  |  |  |

## Synced per operation, latency

Median time in µs for a push followed by a pop, both synced. Lower is better.

| operation | payload | java | pmqueue | pmqueue-excl | sqlite | queue-file | pmqueue vs java | pmqueue-excl vs java |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| push + pop | 1,024 B | 3.02K (2.96K–3.03K) | 2.72K (2.69K–2.78K) | 2.68K (2.58K–2.83K) | 3.10K (3.03K–3.19K) | 7.26K (6.61K–7.46K) | 1.11x | 1.13x |

99th percentile time in µs for a push followed by a pop, both synced. Lower is better.

| operation | payload | java | pmqueue | pmqueue-excl | sqlite | queue-file | pmqueue vs java | pmqueue-excl vs java |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| push + pop | 1,024 B | 4.97K (4.57K–15.9K) | 3.90K (3.57K–4.22K) | 3.76K (3.32K–4.30K) | 4.85K (4.39K–5.72K) | 9.55K (8.16K–10.0K) | 1.27x | 1.32x |

Maximum time in µs for a push followed by a pop, both synced. Lower is better.

| operation | payload | java | pmqueue | pmqueue-excl | sqlite | queue-file | pmqueue vs java | pmqueue-excl vs java |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| push + pop | 1,024 B | 5.79K (4.81K–30.5K) | 4.57K (4.26K–4.97K) | 4.64K (3.60K–5.03K) | 5.13K (4.97K–9.21K) | 9.93K (8.79K–10.6K) | 1.27x | 1.25x |

## Synced per operation, many threads

Messages of 1,024 B per second, all threads together, on one queue.

| operation | threads | java | pmqueue | pmqueue-excl | sqlite | pmqueue vs java | pmqueue-excl vs java |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| push | 1 | 650 (529–669) | 719 (594–736) | 728 (687–749) | 622 (491–654) | 1.11x | 1.12x |
| push | 4 | 621 (493–638) | 2.61K (2.48K–2.73K) | 2.62K (1.96K–2.73K) | 634 (504–687) | 4.20x | 4.22x |
| push | 16 | 611 (592–624) | 8.29K (7.87K–8.86K) | 9.31K (8.65K–9.81K) | 642 (622–667) | 13.6x | 15.2x |
| pop | 1 | 664 (638–704) | 720 (718–763) | 739 (718–777) | 631 (531–667) | 1.08x | 1.11x |
| pop | 4 | 626 (622–652) | 2.60K (2.55K–2.73K) | 2.74K (2.57K–2.81K) | 628 (608–658) | 4.15x | 4.38x |
| pop | 16 | 622 (558–634) | 8.43K (3.60K–8.60K) | 9.38K (8.58K–9.53K) | 622 (587–631) | 13.6x | 15.1x |

## Synced per 64 messages

Messages per second. One sync covers 64 messages. pmqueue, SQLite and queue-file return once the 64 are on disk. Java's offer returns before that, so a crash can lose up to 63 messages that it accepted; its time includes closing the queue, which writes the rest. Java can't poll in batches.

| operation | payload | java | pmqueue | pmqueue-excl | sqlite | queue-file | pmqueue vs java | pmqueue-excl vs java |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| push, 64 at a time | 1,024 B | 35.3K (33.6K–36.7K) | 41.7K (39.6K–42.3K) | 41.7K (40.9K–44.4K) | 31.8K (31.1K–33.3K) | 20.6K (19.5K–21.0K) | 1.18x | 1.18x |
| pop, 64 at a time | 1,024 B |  | 44.1K (43.7K–47.3K) | 44.0K (43.8K–46.2K) | 32.6K (32.1K–33.2K) | 42.0K (40.8K–43.9K) |  |  |
| claim + ack, 64 at a time | 1,024 B |  | 43.9K (41.8K–45.2K) | 42.5K (39.2K–44.2K) |  |  |  |  |
