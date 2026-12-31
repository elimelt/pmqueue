# Benchmark results

Intel(R) Xeon(R) Processor @ 2.10GHz, 4 CPUs, Linux 6.18.44-fc-v5705 x86_64. The queue files are on ext4 (rw,relatime,discard,nobarrier,no_prefetch_block_bitmaps,resv_strict,resuid=65534,resgid=65534). Java: OpenJDK Runtime Environment (build 21.0.13.1+2-1-24.04.1-Ubuntu). rustc 1.97.0 (2d8144b78 2026-07-07). SQLite 3.55.0. queue-file 2.0.0. pmqueue at 860d35d, Java baseline at db0e464. Trials: 5.

**The file system is mounted with `nobarrier`: a sync writes the data to the disk but does not flush the disk's own cache, so syncs are cheaper here than on most machines, and may not survive a loss of power.**

Each cell is the median of the trials, with the lowest and highest in brackets. `README.md` says what the durability classes mean.

## Synced per operation, one thread

Messages per second, or pairs of push and pop per second. Every call is on disk before it returns. A claim itself is not synced, its ack is.

| operation | payload | java | pmqueue | pmqueue-excl | sqlite | queue-file | pmqueue vs java | pmqueue-excl vs java |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| push | 64 B | 8.34K (6.29K–10.2K) | 15.5K (14.8K–16.1K) | 16.2K (15.4K–22.8K) | 8.42K (6.73K–10.3K) | 7.74K (7.10K–8.86K) | 1.85x | 1.95x |
| push | 1,024 B | 5.82K (5.49K–6.27K) | 12.9K (11.8K–13.6K) | 16.7K (13.4K–20.9K) | 7.47K (7.21K–9.40K) | 6.92K (5.44K–8.47K) | 2.22x | 2.87x |
| push | 8,192 B | 4.09K (3.49K–5.81K) | 9.46K (8.42K–14.6K) | 10.7K (8.99K–13.1K) | 5.70K (5.14K–6.20K) | 3.55K (2.99K–4.82K) | 2.31x | 2.61x |
| push | 65,536 B | 2.02K (1.91K–2.23K) | 3.48K (3.27K–3.77K) | 3.81K (3.60K–4.13K) | 2.45K (2.15K–3.00K) | 2.73K (2.49K–2.82K) | 1.72x | 1.89x |
| pop | 64 B | 7.32K (6.12K–9.48K) | 14.9K (14.3K–19.9K) | 17.0K (15.6K–23.0K) | 5.07K (4.00K–9.11K) | 16.0K (13.4K–17.0K) | 2.04x | 2.32x |
| pop | 1,024 B | 7.97K (5.55K–9.07K) | 17.2K (9.92K–20.2K) | 15.8K (14.9K–24.2K) | 7.57K (5.84K–10.6K) | 16.1K (14.9K–23.9K) | 2.16x | 1.98x |
| pop | 8,192 B | 6.48K (5.96K–8.10K) | 14.5K (13.6K–17.2K) | 13.2K (10.2K–18.7K) | 5.82K (4.48K–7.21K) | 14.4K (10.8K–17.6K) | 2.24x | 2.03x |
| pop | 65,536 B | 4.31K (3.65K–5.52K) | 10.6K (9.60K–12.9K) | 11.6K (10.2K–14.2K) | 3.83K (3.01K–4.44K) | 10.4K (8.89K–13.0K) | 2.47x | 2.69x |
| push + pop | 1,024 B | 3.32K (3.05K–3.56K) | 7.39K (6.26K–10.1K) | 8.39K (7.20K–11.9K) | 3.61K (3.26K–4.40K) | 2.01K (1.65K–2.48K) | 2.22x | 2.52x |
| claim + ack | 1,024 B |  | 17.6K (13.9K–18.4K) | 14.2K (11.1K–21.5K) |  |  |  |  |

## Synced per operation, latency

Median time in µs for a push followed by a pop, both synced. Lower is better.

| operation | payload | java | pmqueue | pmqueue-excl | sqlite | queue-file | pmqueue vs java | pmqueue-excl vs java |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| push + pop | 1,024 B | 253 (228–269) | 104 (75.2–113) | 88.3 (64.0–106) | 233 (198–244) | 456 (357–542) | 2.44x | 2.87x |

99th percentile time in µs for a push followed by a pop, both synced. Lower is better.

| operation | payload | java | pmqueue | pmqueue-excl | sqlite | queue-file | pmqueue vs java | pmqueue-excl vs java |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| push + pop | 1,024 B | 1.19K (962–1.51K) | 593 (555–907) | 483 (332–625) | 1.05K (744–1.25K) | 1.67K (964–2.31K) | 2.00x | 2.45x |

Maximum time in µs for a push followed by a pop, both synced. Lower is better.

| operation | payload | java | pmqueue | pmqueue-excl | sqlite | queue-file | pmqueue vs java | pmqueue-excl vs java |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| push + pop | 1,024 B | 2.15K (1.76K–2.78K) | 2.70K (1.29K–3.21K) | 2.54K (1.52K–3.30K) | 2.77K (2.31K–3.27K) | 2.88K (2.17K–3.81K) | 0.80x | 0.85x |

## Synced per operation, many threads

Messages of 1,024 B per second, all threads together, on one queue.

| operation | threads | java | pmqueue | pmqueue-excl | sqlite | pmqueue vs java | pmqueue-excl vs java |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| push | 1 | 5.50K (5.18K–6.65K) | 14.1K (12.6K–16.0K) | 13.3K (12.9K–15.7K) | 6.99K (6.23K–8.12K) | 2.56x | 2.43x |
| push | 4 | 3.70K (3.27K–4.65K) | 22.3K (20.2K–27.4K) | 24.0K (19.5K–27.3K) | 6.97K (6.61K–9.03K) | 6.02x | 6.48x |
| push | 16 | 3.49K (3.03K–3.73K) | 44.4K (41.8K–48.5K) | 51.7K (45.9K–54.9K) | 7.05K (6.80K–7.68K) | 12.7x | 14.8x |
| pop | 1 | 7.81K (6.05K–8.62K) | 14.4K (13.1K–16.9K) | 14.0K (13.2K–20.5K) | 7.36K (5.32K–7.99K) | 1.84x | 1.79x |
| pop | 4 | 5.35K (3.21K–6.55K) | 26.4K (21.8K–32.9K) | 27.9K (20.8K–30.5K) | 7.50K (5.82K–8.46K) | 4.94x | 5.21x |
| pop | 16 | 3.72K (3.02K–4.79K) | 64.7K (54.5K–74.5K) | 67.2K (60.8K–74.0K) | 6.96K (5.87K–7.28K) | 17.4x | 18.1x |

## Synced per 64 messages

Messages per second. One sync covers 64 messages. pmqueue, SQLite and queue-file return once the 64 are on disk. Java's offer returns before that, so a crash can lose up to 63 messages that it accepted; its time includes closing the queue, which writes the rest. Java can't poll in batches.

| operation | payload | java | pmqueue | pmqueue-excl | sqlite | queue-file | pmqueue vs java | pmqueue-excl vs java |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| push, 64 at a time | 64 B | 258K (234K–278K) | 718K (704K–824K) | 772K (629K–868K) | 263K (254K–346K) | 231K (190K–269K) | 2.78x | 2.99x |
| push, 64 at a time | 1,024 B | 122K (116K–152K) | 221K (188K–273K) | 224K (204K–342K) | 101K (97.9K–116K) | 151K (121K–199K) | 1.81x | 1.83x |
| push, 64 at a time | 8,192 B | 45.1K (43.3K–47.6K) | 57.5K (53.5K–63.6K) | 56.6K (56.4K–62.3K) | 28.3K (25.7K–32.1K) | 55.1K (53.1K–64.7K) | 1.28x | 1.26x |
| push, 64 at a time | 65,536 B | 9.14K (8.36K–9.79K) | 13.2K (12.7K–14.2K) | 13.4K (13.1K–14.2K) | 4.33K (3.95K–5.01K) | 12.9K (12.3K–13.4K) | 1.45x | 1.47x |
| pop, 64 at a time | 64 B |  | 798K (685K–1.03M) | 886K (808K–1.08M) | 258K (224K–307K) | 396K (381K–526K) |  |  |
| pop, 64 at a time | 1,024 B |  | 676K (507K–799K) | 665K (614K–715K) | 93.9K (92.4K–112K) | 329K (281K–367K) |  |  |
| pop, 64 at a time | 8,192 B |  | 142K (116K–156K) | 125K (103K–132K) | 50.6K (50.2K–58.4K) | 138K (124K–176K) |  |  |
| pop, 64 at a time | 65,536 B |  | 39.5K (30.9K–44.5K) | 41.1K (38.2K–44.1K) | 23.3K (21.7K–24.6K) | 28.8K (24.1K–33.3K) |  |  |
| claim + ack, 64 at a time | 1,024 B |  | 463K (397K–562K) | 467K (413K–549K) |  |  |  |  |

## Not synced

Messages per second. Every call hands its data to the operating system before it returns, so it survives a crash of the process but not a loss of power. Java has no such mode.

| operation | payload | pmqueue | pmqueue-excl | sqlite | queue-file |
| --- | --- | ---: | ---: | ---: | ---: |
| push | 64 B | 861K (650K–903K) | 1.98M (1.52M–2.13M) | 162K (126K–178K) | 1.03M (947K–1.06M) |
| push | 1,024 B | 575K (535K–611K) | 1.04M (733K–1.10M) | 119K (87.3K–134K) | 506K (426K–519K) |
| push | 8,192 B | 196K (187K–211K) | 214K (190K–296K) | 54.8K (39.5K–58.9K) | 92.8K (86.5K–96.6K) |
| push | 65,536 B | 44.6K (37.6K–46.8K) | 43.8K (37.7K–46.9K) | 11.3K (9.03K–13.1K) | 18.1K (17.4K–19.1K) |
| pop | 64 B | 751K (647K–817K) | 1.29M (1.23M–1.43M) | 151K (115K–166K) | 909K (747K–988K) |
| pop | 1,024 B | 678K (538K–707K) | 1.20M (1.04M–1.28M) | 102K (88.9K–104K) | 623K (562K–687K) |
| pop | 8,192 B | 355K (331K–365K) | 465K (459K–490K) | 61.7K (57.7K–71.4K) | 208K (194K–219K) |
| pop | 65,536 B | 65.6K (49.9K–70.3K) | 65.2K (64.1K–68.3K) | 22.5K (21.6K–23.6K) | 32.1K (27.6K–32.6K) |
| push, 64 at a time | 64 B | 16.8M (12.9M–17.9M) | 18.5M (17.7M–23.4M) | 913K (800K–1.26M) | 5.31M (4.29M–5.42M) |
| push, 64 at a time | 1,024 B | 2.69M (2.15M–2.77M) | 2.62M (2.45M–2.85M) | 444K (363K–547K) | 1.07M (1.03M–1.22M) |
| push, 64 at a time | 8,192 B | 178K (157K–190K) | 187K (177K–193K) | 86.8K (76.0K–103K) | 171K (155K–177K) |
| push, 64 at a time | 65,536 B | 39.1K (34.3K–42.9K) | 40.4K (36.4K–41.6K) | 12.5K (12.0K–13.1K) | 21.3K (19.7K–22.2K) |
| pop, 64 at a time | 64 B | 10.3M (8.63M–11.3M) | 11.1M (10.1M–12.8M) | 1.54M (1.30M–1.68M) | 1.15M (1.11M–1.21M) |
| pop, 64 at a time | 1,024 B | 3.04M (2.72M–3.39M) | 3.43M (3.18M–4.01M) | 539K (481K–595K) | 683K (570K–883K) |
| pop, 64 at a time | 8,192 B | 305K (282K–359K) | 272K (223K–313K) | 247K (188K–289K) | 208K (197K–238K) |
| pop, 64 at a time | 65,536 B | 56.0K (52.5K–62.7K) | 57.7K (55.1K–63.1K) | 33.6K (29.1K–34.7K) | 32.8K (29.4K–35.1K) |
| claim + ack | 1,024 B | 365K (351K–397K) | 623K (538K–733K) |  |  |
| claim + ack, 64 at a time | 1,024 B | 1.85M (1.64M–2.00M) | 1.87M (1.81M–1.97M) |  |  |

## Not synced, many threads

Messages of 1,024 B per second, all threads together, on one queue.

| operation | threads | pmqueue | pmqueue-excl | sqlite |
| --- | --- | ---: | ---: | ---: |
| push | 1 | 564K (552K–584K) | 1.00M (767K–1.10M) | 117K (96.7K–121K) |
| push | 4 | 237K (217K–257K) | 307K (292K–318K) | 104K (98.3K–117K) |
| push | 16 | 200K (198K–224K) | 228K (219K–232K) | 89.6K (84.8K–91.3K) |
| pop | 1 | 623K (513K–663K) | 1.06M (861K–1.15M) | 79.0K (73.2K–100K) |
| pop | 4 | 422K (411K–431K) | 503K (472K–529K) | 86.4K (80.4K–97.9K) |
| pop | 16 | 369K (353K–403K) | 467K (423K–483K) | 77.2K (71.1K–89.3K) |

## Opening a queue

Median time in µs to open a queue that holds messages of 1,024 B, see whether it is empty, and close it. The file is in the page cache. Lower is better.

| messages in the queue | java | pmqueue | sqlite | queue-file | pmqueue vs java |
| --- | ---: | ---: | ---: | ---: | ---: |
| 5,000 | 3.43K (1.81K–3.98K) | 152 (94.2–185) | 83.0 (78.6–86.4) | 5.65 (3.98–5.87) | 22.6x |
| 200,000 | 4.01K (2.15K–4.28K) | 361 (249–391) | 85.4 (72.2–144) | 5.13 (4.03–5.21) | 11.1x |
