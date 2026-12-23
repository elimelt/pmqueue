# Results of the application benchmarks

Intel(R) Xeon(R) Processor @ 2.10GHz, 4 CPUs, Linux 6.18.44-fc-v5705 x86_64. The queue files are on ext4 (rw,relatime,discard,nobarrier,no_prefetch_block_bitmaps,resv_strict,resuid=65534,resgid=65534). rustc 1.97.0 (2d8144b78 2026-07-07). SQLite 3.55.0. pmqueue at 860d35d. Trials: 3.

**The file system is mounted with `nobarrier`: a sync writes the data to the disk but does not flush the disk's own cache, so syncs are cheaper here than on most machines, and may not survive a loss of power.**

Each cell is the median of the trials, with the lowest and highest in brackets. `README.md` says what is measured.

## Producer and consumer processes

As fast as they can, with messages of 1,024 B. Pushes and acks are synced. The rate counts messages from the first push to the last ack. The latency is from the start of the push to the delivery. Here most of it is time spent in the queue behind other messages, so it says more about how producers and consumers compare than about speed.

| processes |  | pmqueue | sqlite |
| --- | --- | ---: | ---: |
| 1 + 1 | messages/s | 7.72K (6.56K–7.87K) | 3.78K (3.10K–4.15K) |
| 1 + 1 | p50, µs | 162K (22.3K–203K) | 1.12M (937K–1.19M) |
| 1 + 1 | p99, µs | 255K (66.2K–328K) | 1.33M (1.12M–1.42M) |
| 4 + 4 | messages/s | 6.17K (5.51K–6.18K) | 3.41K (2.80K–4.18K) |
| 4 + 4 | p50, µs | 100K (84.7K–127K) | 963K (912K–1.20M) |
| 4 + 4 | p99, µs | 196K (153K–226K) | 1.15M (1.12M–1.36M) |

The same with producers that send at a fixed rate, all together. Latency from when a message was due to its delivery. Lower is better.

| processes | messages/s |  | pmqueue | sqlite |
| --- | --- | --- | ---: | ---: |
| 1 + 1 | 500 | p50, µs | 547 (437–596) | 1.26K (1.22K–1.28K) |
| 1 + 1 | 500 | p99, µs | 2.32K (2.32K–2.33K) | 6.18K (5.55K–8.04K) |
| 4 + 4 | 500 | p50, µs | 480 (431–584) | 1.10K (1.09K–1.16K) |
| 4 + 4 | 500 | p99, µs | 2.32K (2.32K–2.33K) | 11.0K (10.3K–22.5K) |

## Jobs at a fixed rate

Jobs of 1,024 B arrive at a fixed rate in one process, and 8 workers take 1 ms for each. Pushes and acks are synced. Latency from when a job was due to when a worker has it, and to when it is acknowledged. "Late" is how long after the last arrival all were done: much more than a few ms means that the engine can't keep up. Lower is better.

| jobs/s |  | pmqueue | sqlite |
| --- | --- | ---: | ---: |
| 200 | p50, µs | 258 (233–259) | 809 (801–829) |
| 200 | p99, µs | 490 (450–592) | 2.06K (1.94K–2.15K) |
| 200 | done p50, µs | 1.66K (1.62K–1.72K) | 2.91K (2.76K–2.94K) |
| 200 | done p99, µs | 2.83K (2.66K–2.92K) | 5.52K (5.03K–5.55K) |
| 200 | late, ms | 0.00 (0.00–0.00) | 0.50 (0.00–5.60) |
| 400 | p50, µs | 209 (206–209) | 690 (662–707) |
| 400 | p99, µs | 417 (376–497) | 12.5K (4.60K–20.0K) |
| 400 | done p50, µs | 1.63K (1.59K–1.63K) | 2.88K (2.88K–3.02K) |
| 400 | done p99, µs | 2.40K (2.24K–2.89K) | 56.0K (40.8K–56.2K) |
| 400 | late, ms | 0.00 (0.00–0.00) | 0.80 (0.00–2.80) |
| 3,000 | p50, µs | 110 (99.6–113) | 1.04M (975K–1.06M) |
| 3,000 | p99, µs | 649 (359–850) | 1.51M (1.46M–1.66M) |
| 3,000 | done p50, µs | 1.33K (1.31K–1.36K) | 1.05M (979K–1.06M) |
| 3,000 | done p99, µs | 2.66K (2.19K–3.09K) | 1.51M (1.46M–1.67M) |
| 3,000 | late, ms | 1.30 (1.30–1.50) | 1.49K (1.47K–1.53K) |

## Sustained load, synced

4 threads that each push a message and pop one, on top of a standing backlog. Sizes are 64 B to 16 KiB. The rate counts such pairs in each second of the run. Latency is that of single calls.

|  | pmqueue | sqlite |
| --- | ---: | ---: |
| pairs/s, median second | 10.6K (10.6K–12.4K) | 4.54K (4.33K–4.96K) |
| pairs/s, worst second | 8.58K (8.51K–9.95K) | 3.99K (3.26K–4.21K) |
| p99, µs | 702 (592–739) | 517 (417–535) |
| slowest call, ms | 27.6 (16.7–35.5) | 11.7K (11.2K–13.4K) |
| live data at the end, MB | 295 (293–295) | 298 (296–298) |
| file at the end, MB | 318 (318–318) | 337 (337–338) |
| largest file, MB | 318 (318–318) | 342 (342–342) |

## Sustained load, not synced

4 threads that each push a message and pop one, on top of a standing backlog. Sizes are 64 B to 16 KiB. The rate counts such pairs in each second of the run. Latency is that of single calls.

|  | pmqueue | sqlite |
| --- | ---: | ---: |
| pairs/s, median second | 107K (104K–119K) | 39.5K (38.3K–41.3K) |
| pairs/s, worst second | 103K (101K–111K) | 35.8K (34.5K–39.6K) |
| p99, µs | 97.5 (85.8–98.0) | 51.6 (47.5–52.9) |
| slowest call, ms | 22.3 (21.5–24.3) | 2.54K (2.44K–2.94K) |
| live data at the end, MB | 293 (293–295) | 292 (290–294) |
| file at the end, MB | 333 (332–333) | 339 (338–339) |
| largest file, MB | 333 (332–333) | 343 (342–343) |

## After kill -9

A process with 4 threads that push, claim and ack gets killed, several times in each run. Time from opening the queue to having claimed a message. Lower is better. No acknowledged push was missing in any run, or the run would have failed.

|  | pmqueue | sqlite |
| --- | ---: | ---: |
| median, µs | 1.30K (1.10K–1.54K) | 4.80K (4.24K–5.26K) |
| slowest, µs | 1.79K (1.50K–1.98K) | 6.05K (4.66K–6.73K) |
| messages/s before the kill | 10.0K (9.50K–11.3K) | 3.07K (2.89K–3.72K) |
