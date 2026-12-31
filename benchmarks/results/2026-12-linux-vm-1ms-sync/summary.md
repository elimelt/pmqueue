# Benchmark results

Intel(R) Xeon(R) Processor @ 2.10GHz, 4 CPUs, Linux 6.18.44-fc-v5705 x86_64. The queue files are on ext4 (rw,relatime,discard,nobarrier,no_prefetch_block_bitmaps,resv_strict,resuid=65534,resgid=65534). Java: OpenJDK Runtime Environment (build 21.0.13.1+2-1-24.04.1-Ubuntu). rustc 1.97.0 (2d8144b78 2026-07-07). SQLite 3.55.0. queue-file 2.0.0. pmqueue at 860d35d, Java baseline at db0e464. Trials: 5.

**Every fsync and fdatasync was made 1,000 µs slower, for all engines.**

**The file system is mounted with `nobarrier`: a sync writes the data to the disk but does not flush the disk's own cache, so syncs are cheaper here than on most machines, and may not survive a loss of power.**

Each cell is the median of the trials, with the lowest and highest in brackets. `README.md` says what the durability classes mean.

## Synced per operation, one thread

Messages per second, or pairs of push and pop per second. Every call is on disk before it returns. A claim itself is not synced, its ack is.

| operation | payload | java | pmqueue | pmqueue-excl | sqlite | queue-file | pmqueue vs java | pmqueue-excl vs java |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| push | 1,024 B | 694 (644–724) | 728 (622–763) | 738 (696–796) | 629 (560–668) | 362 (352–381) | 1.05x | 1.06x |
| pop | 1,024 B | 677 (634–685) | 737 (723–766) | 735 (714–772) | 629 (606–654) | 743 (720–782) | 1.09x | 1.09x |
| push + pop | 1,024 B | 338 (314–355) | 360 (357–382) | 370 (358–388) | 318 (313–338) | 139 (133–151) | 1.06x | 1.09x |
| claim + ack | 1,024 B |  | 708 (684–782) | 730 (704–753) |  |  |  |  |

## Synced per operation, latency

Median time in µs for a push followed by a pop, both synced. Lower is better.

| operation | payload | java | pmqueue | pmqueue-excl | sqlite | queue-file | pmqueue vs java | pmqueue-excl vs java |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| push + pop | 1,024 B | 2.93K (2.76K–3.10K) | 2.74K (2.58K–2.76K) | 2.66K (2.54K–2.76K) | 3.09K (2.95K–3.12K) | 7.06K (6.55K–7.38K) | 1.07x | 1.10x |

99th percentile time in µs for a push followed by a pop, both synced. Lower is better.

| operation | payload | java | pmqueue | pmqueue-excl | sqlite | queue-file | pmqueue vs java | pmqueue-excl vs java |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| push + pop | 1,024 B | 3.85K (3.47K–5.37K) | 3.62K (3.40K–3.96K) | 3.70K (3.37K–4.29K) | 4.61K (3.67K–5.15K) | 9.33K (8.28K–10.1K) | 1.06x | 1.04x |

Maximum time in µs for a push followed by a pop, both synced. Lower is better.

| operation | payload | java | pmqueue | pmqueue-excl | sqlite | queue-file | pmqueue vs java | pmqueue-excl vs java |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| push + pop | 1,024 B | 5.51K (4.23K–6.83K) | 4.29K (3.62K–5.10K) | 4.40K (3.94K–6.84K) | 5.18K (3.89K–5.71K) | 9.99K (8.66K–11.4K) | 1.29x | 1.25x |

## Synced per operation, many threads

Messages of 1,024 B per second, all threads together, on one queue.

| operation | threads | java | pmqueue | pmqueue-excl | sqlite | pmqueue vs java | pmqueue-excl vs java |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| push | 1 | 652 (641–689) | 712 (704–737) | 712 (693–729) | 586 (530–598) | 1.09x | 1.09x |
| push | 4 | 599 (581–617) | 2.60K (2.50K–2.76K) | 2.66K (2.61K–2.75K) | 629 (581–677) | 4.34x | 4.44x |
| push | 16 | 604 (579–614) | 9.33K (9.07K–9.62K) | 9.30K (8.87K–9.72K) | 594 (586–629) | 15.4x | 15.4x |
| pop | 1 | 670 (633–723) | 733 (684–746) | 714 (683–794) | 615 (565–658) | 1.09x | 1.07x |
| pop | 4 | 609 (600–620) | 2.70K (2.45K–2.76K) | 2.67K (2.51K–2.75K) | 625 (572–676) | 4.43x | 4.38x |
| pop | 16 | 622 (596–630) | 9.39K (9.11K–9.92K) | 9.68K (9.11K–10.1K) | 624 (605–643) | 15.1x | 15.6x |

## Synced per 64 messages

Messages per second. One sync covers 64 messages. pmqueue, SQLite and queue-file return once the 64 are on disk. Java's offer returns before that, so a crash can lose up to 63 messages that it accepted; its time includes closing the queue, which writes the rest. Java can't poll in batches.

| operation | payload | java | pmqueue | pmqueue-excl | sqlite | queue-file | pmqueue vs java | pmqueue-excl vs java |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| push, 64 at a time | 1,024 B | 36.0K (33.0K–36.9K) | 40.4K (38.5K–42.7K) | 41.6K (40.0K–42.2K) | 33.6K (32.9K–35.9K) | 20.8K (20.1K–21.7K) | 1.12x | 1.16x |
| pop, 64 at a time | 1,024 B |  | 45.4K (40.5K–47.5K) | 44.4K (43.4K–48.4K) | 33.2K (32.6K–33.9K) | 43.5K (43.1K–44.7K) |  |  |
| claim + ack, 64 at a time | 1,024 B |  | 45.6K (44.8K–47.7K) | 43.1K (37.3K–44.0K) |  |  |  |  |
