Run on 2026-12-29T12:15:20+00:00 with `python -m harness.latency --system hookgate --out <out>`.

System under test: hookgate.

Machine: Apple M4 Pro, 12 logical CPUs, 24.0 GiB, macOS-15.7.7-arm64-arm-64bit-Mach-O, Python 3.13.5 (arm64). Versions: hookgate 63801a0, postgresql 17.12 (Debian 17.12-1.pgdg13+1).

Settings: system hookgate, lease_seconds 8.0, connect_timeout 1.0, read_timeout 2.0, concurrency 8, poll_interval 0.1, max_attempts 12, rates 50 200, seconds 30, repeats 3, seed 1, sender_threads 32, receiver_keep_alive yes, workers 1 4.

- *Latency*: from the moment a webhook was due to be sent to its first arrival at the receiver, in ms. Each figure is the median of the runs (lowest-highest).
- *Ingest*: from sending a webhook to ingest's answer, in ms.
- *Sender late*: from the moment a webhook was due to the moment it was sent, in ms.
- *Fell behind*: runs that ended the sending with more than 1 s of webhooks waiting. Their latency grows with the length of the run.

| Workers | A second | Runs | Latency p50 | Latency p99 | Latency max | Ingest p50 | Ingest p99 | Sender late p99 | Fell behind | Duplicates | Missing | Not accepted | Worker restarts |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 50 | 3 | 50.7 (50.0-51.6) | 112.4 (110.9-113.1) | 135.8 (117.7-141.9) | 4.5 (3.9-4.6) | 11.9 (9.7-12.7) | 1.3 (0.6-1.3) | 0 | 0 | 0 | 0 | 0 |
| 1 | 200 | 3 | 50.3 (49.2-50.4) | 107.9 (107.3-108.3) | 118.1 (112.4-162.4) | 2.5 (2.4-2.5) | 6.1 (5.4-6.5) | 0.5 (0.5-0.5) | 0 | 0 | 0 | 0 | 0 |
| 4 | 50 | 3 | 38.9 (34.2-42.1) | 100.5 (98.3-100.9) | 111.3 (108.0-118.6) | 4.4 (4.4-4.5) | 11.8 (10.0-12.0) | 1.1 (0.9-1.3) | 0 | 0 | 0 | 0 | 0 |
| 4 | 200 | 3 | 34.0 (29.8-36.1) | 95.7 (94.5-96.3) | 104.1 (103.7-107.7) | 2.6 (2.6-2.7) | 5.9 (5.6-6.3) | 0.5 (0.5-0.5) | 0 | 0 | 0 | 0 | 0 |
