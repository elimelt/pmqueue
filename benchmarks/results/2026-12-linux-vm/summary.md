# Benchmark results

Intel(R) Xeon(R) Processor @ 2.10GHz, 4 CPUs, Linux 6.18.44-fc-v4990 x86_64. The queue files are on ext4 (rw,relatime,discard,nobarrier,no_prefetch_block_bitmaps,resv_strict,resuid=65534,resgid=65534). Java: OpenJDK Runtime Environment (build 21.0.13.1+2-1-24.04.1-Ubuntu). rustc 1.97.0 (2d8144b78 2026-07-07). SQLite 3.55.0. queue-file 2.0.0. pmqueue at ac02932, Java baseline at db0e464. Trials: 5.

**The file system is mounted with `nobarrier`: a sync writes the data to the disk but does not flush the disk's own cache, so syncs are cheaper here than on most machines, and may not survive a loss of power.**

Each cell is the median of the trials, with the lowest and highest in brackets. `README.md` says what the durability classes mean.

## Synced per operation, one thread

Messages per second, or pairs of push and pop per second. Every call is on disk before it returns. A claim itself is not synced, its ack is.

| operation | payload | java | pmqueue | pmqueue-excl | sqlite | queue-file | pmqueue vs java | pmqueue-excl vs java |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| push | 64 B | 7.11K (6.21K–8.23K) | 13.3K (12.0K–16.1K) | 15.6K (13.1K–16.3K) | 6.98K (5.66K–9.33K) | 7.81K (6.35K–8.46K) | 1.88x | 2.19x |
| push | 1,024 B | 6.02K (5.65K–7.26K) | 12.4K (11.3K–18.0K) | 13.8K (13.6K–19.9K) | 6.37K (5.14K–8.19K) | 5.36K (4.55K–6.22K) | 2.06x | 2.29x |
| push | 8,192 B | 4.25K (3.80K–4.47K) | 9.82K (9.18K–14.4K) | 10.4K (8.68K–13.5K) | 5.72K (5.19K–7.46K) | 3.88K (2.38K–4.98K) | 2.31x | 2.45x |
| push | 65,536 B | 2.13K (1.76K–2.51K) | 3.63K (3.09K–4.20K) | 3.77K (3.35K–4.21K) | 2.41K (2.27K–2.99K) | 2.57K (2.19K–3.09K) | 1.70x | 1.77x |
| pop | 64 B | 8.72K (6.58K–10.7K) | 15.8K (14.4K–26.1K) | 17.0K (12.6K–23.6K) | 6.66K (5.93K–8.66K) | 16.0K (13.6K–17.5K) | 1.82x | 1.95x |
| pop | 1,024 B | 7.38K (6.24K–8.39K) | 15.5K (13.5K–15.9K) | 15.7K (11.9K–17.9K) | 8.24K (6.20K–9.16K) | 16.6K (14.4K–16.9K) | 2.09x | 2.13x |
| pop | 8,192 B | 6.40K (6.23K–10.6K) | 13.0K (12.5K–16.1K) | 14.2K (13.1K–18.1K) | 6.04K (4.98K–7.42K) | 12.4K (10.8K–14.4K) | 2.02x | 2.22x |
| pop | 65,536 B | 4.85K (3.38K–6.85K) | 12.5K (9.35K–14.4K) | 10.7K (8.71K–13.7K) | 4.21K (3.07K–4.87K) | 9.72K (9.09K–12.9K) | 2.58x | 2.20x |
| push + pop | 1,024 B | 2.97K (2.93K–3.18K) | 6.59K (5.71K–9.74K) | 7.24K (6.55K–7.69K) | 3.13K (2.35K–4.45K) | 1.77K (1.02K–1.94K) | 2.22x | 2.44x |
| claim + ack | 1,024 B |  | 12.0K (10.5K–18.3K) | 14.6K (10.2K–15.6K) |  |  |  |  |

## Synced per operation, latency

Median time in µs for a push followed by a pop, both synced. Lower is better.

| operation | payload | java | pmqueue | pmqueue-excl | sqlite | queue-file | pmqueue vs java | pmqueue-excl vs java |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| push + pop | 1,024 B | 273 (261–281) | 108 (82.0–136) | 109 (100–110) | 239 (208–285) | 498 (414–580) | 2.53x | 2.51x |

99th percentile time in µs for a push followed by a pop, both synced. Lower is better.

| operation | payload | java | pmqueue | pmqueue-excl | sqlite | queue-file | pmqueue vs java | pmqueue-excl vs java |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| push + pop | 1,024 B | 1.31K (1.10K–1.33K) | 709 (352–901) | 552 (468–867) | 1.15K (828–2.21K) | 2.10K (1.64K–17.1K) | 1.85x | 2.37x |

Maximum time in µs for a push followed by a pop, both synced. Lower is better.

| operation | payload | java | pmqueue | pmqueue-excl | sqlite | queue-file | pmqueue vs java | pmqueue-excl vs java |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| push + pop | 1,024 B | 3.30K (2.28K–9.38K) | 2.14K (1.98K–2.98K) | 1.92K (1.60K–3.06K) | 2.88K (1.32K–19.1K) | 3.31K (2.41K–27.8K) | 1.54x | 1.72x |

## Synced per operation, many threads

Messages of 1,024 B per second, all threads together, on one queue.

| operation | threads | java | pmqueue | pmqueue-excl | sqlite | pmqueue vs java | pmqueue-excl vs java |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| push | 1 | 5.73K (4.76K–6.12K) | 13.7K (12.5K–14.4K) | 13.0K (11.5K–21.5K) | 7.33K (5.86K–8.04K) | 2.39x | 2.28x |
| push | 4 | 2.99K (2.78K–3.56K) | 22.5K (20.9K–24.6K) | 25.1K (22.8K–29.0K) | 8.15K (7.85K–8.31K) | 7.54x | 8.40x |
| push | 16 | 2.82K (2.35K–4.40K) | 39.9K (35.5K–44.7K) | 47.4K (44.3K–51.9K) | 7.09K (6.82K–8.31K) | 14.1x | 16.8x |
| pop | 1 | 8.68K (7.69K–12.3K) | 16.0K (13.3K–20.1K) | 15.7K (14.3K–23.6K) | 7.04K (5.86K–9.56K) | 1.84x | 1.81x |
| pop | 4 | 4.65K (3.10K–6.11K) | 29.8K (27.8K–31.7K) | 30.1K (23.3K–37.9K) | 7.45K (6.98K–9.51K) | 6.42x | 6.47x |
| pop | 16 | 4.28K (3.70K–4.40K) | 49.5K (47.2K–58.2K) | 58.7K (52.4K–69.1K) | 7.43K (6.88K–8.39K) | 11.6x | 13.7x |

## Synced per 64 messages

Messages per second. One sync covers 64 messages. pmqueue, SQLite and queue-file return once the 64 are on disk. Java's offer returns before that, so a crash can lose up to 63 messages that it accepted; its time includes closing the queue, which writes the rest. Java can't poll in batches.

| operation | payload | java | pmqueue | pmqueue-excl | sqlite | queue-file | pmqueue vs java | pmqueue-excl vs java |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| push, 64 at a time | 64 B | 270K (188K–294K) | 739K (660K–872K) | 783K (730K–852K) | 310K (229K–341K) | 232K (172K–313K) | 2.74x | 2.90x |
| push, 64 at a time | 1,024 B | 127K (122K–146K) | 208K (126K–212K) | 252K (218K–266K) | 111K (111K–114K) | 170K (150K–179K) | 1.63x | 1.98x |
| push, 64 at a time | 8,192 B | 46.2K (42.6K–50.5K) | 56.1K (52.7K–64.7K) | 55.8K (51.2K–64.0K) | 29.9K (27.7K–31.7K) | 53.2K (51.7K–62.2K) | 1.21x | 1.21x |
| push, 64 at a time | 65,536 B | 9.77K (9.01K–10.1K) | 14.2K (13.4K–14.4K) | 13.6K (13.1K–13.8K) | 4.91K (4.34K–5.55K) | 13.1K (11.9K–13.4K) | 1.45x | 1.40x |
| pop, 64 at a time | 64 B |  | 888K (697K–1.15M) | 862K (696K–963K) | 260K (248K–283K) | 442K (369K–449K) |  |  |
| pop, 64 at a time | 1,024 B |  | 634K (571K–829K) | 564K (494K–869K) | 105K (91.9K–118K) | 318K (312K–381K) |  |  |
| pop, 64 at a time | 8,192 B |  | 189K (180K–192K) | 157K (151K–162K) | 66.4K (55.9K–68.5K) | 143K (127K–148K) |  |  |
| pop, 64 at a time | 65,536 B |  | 48.1K (43.5K–51.7K) | 43.9K (42.2K–49.5K) | 24.3K (23.4K–29.6K) | 29.1K (28.6K–32.4K) |  |  |
| claim + ack, 64 at a time | 1,024 B |  | 484K (452K–669K) | 509K (458K–529K) |  |  |  |  |

## Not synced

Messages per second. Every call hands its data to the operating system before it returns, so it survives a crash of the process but not a loss of power. Java has no such mode.

| operation | payload | pmqueue | pmqueue-excl | sqlite | queue-file |
| --- | --- | ---: | ---: | ---: | ---: |
| push | 64 B | 801K (635K–951K) | 2.39M (2.18M–2.62M) | 168K (140K–176K) | 979K (962K–1.09M) |
| push | 1,024 B | 620K (565K–635K) | 1.30M (1.05M–1.34M) | 132K (95.9K–153K) | 515K (496K–545K) |
| push | 8,192 B | 200K (167K–215K) | 268K (208K–279K) | 59.8K (54.9K–64.7K) | 101K (96.5K–109K) |
| push | 65,536 B | 40.7K (39.7K–47.0K) | 45.8K (40.8K–53.1K) | 12.7K (12.0K–13.6K) | 18.8K (17.9K–20.5K) |
| pop | 64 B | 703K (619K–747K) | 1.51M (1.41M–1.56M) | 165K (149K–212K) | 1.04M (966K–1.23M) |
| pop | 1,024 B | 658K (606K–730K) | 1.39M (1.31M–1.42M) | 107K (97.7K–113K) | 689K (622K–824K) |
| pop | 8,192 B | 347K (339K–352K) | 518K (503K–582K) | 75.6K (72.0K–80.8K) | 214K (203K–222K) |
| pop | 65,536 B | 73.7K (59.3K–77.9K) | 75.1K (70.2K–79.8K) | 23.2K (21.5K–25.6K) | 32.4K (31.6K–37.8K) |
| push, 64 at a time | 64 B | 15.9M (14.9M–16.8M) | 21.1M (17.4M–21.8M) | 1.04M (874K–1.31M) | 5.57M (5.23M–6.10M) |
| push, 64 at a time | 1,024 B | 2.80M (2.50M–2.94M) | 2.94M (2.01M–3.21M) | 486K (455K–530K) | 1.22M (994K–1.26M) |
| push, 64 at a time | 8,192 B | 191K (185K–197K) | 181K (167K–209K) | 92.3K (81.3K–112K) | 164K (150K–170K) |
| push, 64 at a time | 65,536 B | 38.0K (35.1K–39.9K) | 42.4K (34.3K–46.0K) | 14.3K (13.7K–15.3K) | 21.3K (20.1K–21.6K) |
| pop, 64 at a time | 64 B | 9.91M (6.98M–11.0M) | 11.4M (9.56M–12.9M) | 1.51M (1.15M–1.61M) | 1.12M (1.11M–1.14M) |
| pop, 64 at a time | 1,024 B | 3.27M (3.16M–3.86M) | 3.34M (2.96M–3.68M) | 599K (575K–634K) | 746K (727K–875K) |
| pop, 64 at a time | 8,192 B | 371K (279K–396K) | 296K (271K–316K) | 268K (264K–291K) | 223K (214K–235K) |
| pop, 64 at a time | 65,536 B | 57.2K (56.3K–60.2K) | 58.1K (52.5K–64.4K) | 35.8K (29.3K–40.6K) | 34.0K (33.9K–35.6K) |
| claim + ack | 1,024 B | 339K (326K–341K) | 706K (617K–802K) |  |  |
| claim + ack, 64 at a time | 1,024 B | 2.02M (1.87M–2.04M) | 2.13M (2.10M–2.30M) |  |  |

## Opening a queue

Median time in µs to open a queue that holds messages of 1,024 B, see whether it is empty, and close it. The file is in the page cache. Lower is better.

| messages in the queue | java | pmqueue | sqlite | queue-file | pmqueue vs java |
| --- | ---: | ---: | ---: | ---: | ---: |
| 5,000 | 3.53K (2.10K–3.70K) | 124 (94.2–145) | 82.0 (81.0–111) | 4.92 (3.87–5.06) | 28.5x |
| 200,000 | 3.89K (2.19K–4.17K) | 351 (286–508) | 82.0 (62.6–119) | 4.41 (3.89–5.02) | 11.1x |
