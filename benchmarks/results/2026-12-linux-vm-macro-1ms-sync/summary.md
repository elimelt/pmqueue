# Results of the application benchmarks

Intel(R) Xeon(R) Processor @ 2.10GHz, 4 CPUs, Linux 6.18.44-fc-v5705 x86_64. The queue files are on ext4 (rw,relatime,discard,nobarrier,no_prefetch_block_bitmaps,resv_strict,resuid=65534,resgid=65534). rustc 1.97.0 (2d8144b78 2026-07-07). SQLite 3.55.0. pmqueue at 860d35d. Trials: 3.

**Every fsync and fdatasync was made 1,000 µs slower, for all engines.**

**The file system is mounted with `nobarrier`: a sync writes the data to the disk but does not flush the disk's own cache, so syncs are cheaper here than on most machines, and may not survive a loss of power.**

Each cell is the median of the trials, with the lowest and highest in brackets. `README.md` says what is measured.

## Producer and consumer processes

As fast as they can, with messages of 1,024 B. Pushes and acks are synced. The rate counts messages from the first push to the last ack. The latency is from the start of the push to the delivery. Here most of it is time spent in the queue behind other messages, so it says more about how producers and consumers compare than about speed.

| processes |  | pmqueue | sqlite |
| --- | --- | ---: | ---: |
| 1 + 1 | messages/s | 704 (686–741) | 324 (309–330) |
| 1 + 1 | p50, µs | 12.2K (5.39K–25.6K) | 1.01M (958K–1.03M) |
| 1 + 1 | p99, µs | 17.0K (7.39K–30.9K) | 1.04M (1.04M–1.05M) |
| 4 + 4 | messages/s | 2.85K (2.60K–2.91K) | 304 (293–317) |
| 4 + 4 | p50, µs | 25.1K (21.8K–30.7K) | 1.03M (332K–1.05M) |
| 4 + 4 | p99, µs | 45.0K (43.9K–59.6K) | 1.05M (345K–1.09M) |

The same with producers that send at a fixed rate, all together. Latency from when a message was due to its delivery. Lower is better.

| processes | messages/s |  | pmqueue | sqlite |
| --- | --- | --- | ---: | ---: |
| 1 + 1 | 100 | p50, µs | 1.15K (1.15K–1.18K) | 3.19K (2.83K–3.92K) |
| 1 + 1 | 100 | p99, µs | 8.49K (8.37K–14.7K) | 6.01K (4.90K–58.9K) |
| 4 + 4 | 100 | p50, µs | 1.13K (1.05K–1.22K) | 2.94K (2.78K–2.99K) |
| 4 + 4 | 100 | p99, µs | 8.37K (8.31K–8.42K) | 6.54K (4.37K–7.42K) |

## Jobs at a fixed rate

Jobs of 1,024 B arrive at a fixed rate in one process, and 8 workers take 1 ms for each. Pushes and acks are synced. Latency from when a job was due to when a worker has it, and to when it is acknowledged. "Late" is how long after the last arrival all were done: much more than a few ms means that the engine can't keep up. Lower is better.

| jobs/s |  | pmqueue | sqlite |
| --- | --- | ---: | ---: |
| 50 | p50, µs | 310 (308–329) | 2.17K (1.92K–2.33K) |
| 50 | p99, µs | 715 (629–808) | 4.67K (3.58K–5.23K) |
| 50 | done p50, µs | 3.04K (3.02K–3.12K) | 5.36K (4.87K–5.75K) |
| 50 | done p99, µs | 5.29K (5.10K–5.29K) | 135K (83.6K–136K) |
| 50 | late, ms | 0.00 (0.00–0.00) | 115 (63.8–116) |
| 100 | p50, µs | 298 (260–298) | 2.05K (2.04K–2.19K) |
| 100 | p99, µs | 466 (452–711) | 3.50K (3.48K–4.24K) |
| 100 | done p50, µs | 3.04K (3.01K–3.25K) | 5.23K (5.13K–5.42K) |
| 100 | done p99, µs | 17.4K (4.93K–18.4K) | 9.34K (7.88K–9.47K) |
| 100 | late, ms | 0.00 (0.00–0.00) | 74.3 (74.0–98.1) |
| 1,000 | p50, µs | 184 (181–197) | 2.46M (2.37M–2.46M) |
| 1,000 | p99, µs | 415 (366–555) | 3.51M (3.45M–3.77M) |
| 1,000 | done p50, µs | 3.40K (3.32K–3.47K) | 2.47M (2.47M–2.51M) |
| 1,000 | done p99, µs | 4.83K (4.51K–5.26K) | 3.53M (3.50M–3.78M) |
| 1,000 | late, ms | 2.20 (2.20–3.00) | 3.39K (3.30K–3.50K) |

## Sustained load, synced

4 threads that each push a message and pop one, on top of a standing backlog. Sizes are 64 B to 16 KiB. The rate counts such pairs in each second of the run. Latency is that of single calls.

|  | pmqueue | sqlite |
| --- | ---: | ---: |
| pairs/s, median second | 1.33K (1.31K–1.35K) | 285 (210–324) |
| pairs/s, worst second | 1.22K (1.17K–1.27K) | 202 (197–224) |
| p99, µs | 2.29K (2.12K–2.38K) | 38.1K (12.4K–81.0K) |
| slowest call, ms | 31.0 (19.0–37.8) | 7.85K (3.94K–8.05K) |
| live data at the end, MB | 295 (295–295) | 294 (294–295) |
| file at the end, MB | 314 (314–314) | 334 (334–334) |
| largest file, MB | 314 (314–314) | 378 (378–420) |

## Sustained load, not synced

4 threads that each push a message and pop one, on top of a standing backlog. Sizes are 64 B to 16 KiB. The rate counts such pairs in each second of the run. Latency is that of single calls.

|  | pmqueue | sqlite |
| --- | ---: | ---: |
| pairs/s, median second | 108K (103K–112K) | 39.1K (35.5K–39.3K) |
| pairs/s, worst second | 104K (97.4K–104K) | 34.1K (31.0K–35.5K) |
| p99, µs | 92.9 (91.4–102) | 52.1 (51.6–59.3) |
| slowest call, ms | 20.1 (20.0–25.8) | 2.43K (2.34K–2.84K) |
| live data at the end, MB | 293 (292–294) | 294 (293–295) |
| file at the end, MB | 333 (333–333) | 338 (338–339) |
| largest file, MB | 333 (333–333) | 343 (342–344) |

## After kill -9

A process with 4 threads that push, claim and ack gets killed, several times in each run. Time from opening the queue to having claimed a message. Lower is better. No acknowledged push was missing in any run, or the run would have failed.

|  | pmqueue | sqlite |
| --- | ---: | ---: |
| median, µs | 3.43K (3.40K–4.80K) | 7.72K (6.90K–10.1K) |
| slowest, µs | 5.09K (5.05K–5.76K) | 8.94K (7.46K–10.4K) |
| messages/s before the kill | 1.28K (1.26K–1.30K) | 302 (287–310) |
