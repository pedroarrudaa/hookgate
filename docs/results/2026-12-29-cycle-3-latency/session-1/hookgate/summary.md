Run on 2026-12-29T10:17:34+00:00 with `python -m harness.latency --system hookgate --out <out>`.

System under test: hookgate.

Machine: Apple M4 Pro, 12 logical CPUs, 24.0 GiB, macOS-15.7.7-arm64-arm-64bit-Mach-O, Python 3.13.5 (arm64). Versions: hookgate 63801a0, postgresql 17.12 (Debian 17.12-1.pgdg13+1).

Settings: system hookgate, lease_seconds 8.0, connect_timeout 1.0, read_timeout 2.0, concurrency 8, poll_interval 0.1, max_attempts 12, rates 50 200, seconds 30, repeats 3, seed 1, sender_threads 32, receiver_keep_alive yes, workers 1 4.

- *Latency*: from the moment a webhook was due to be sent to its first arrival at the receiver, in ms. Each figure is the median of the runs (lowest-highest).
- *Ingest*: from sending a webhook to ingest's answer, in ms.
- *Sender late*: from the moment a webhook was due to the moment it was sent, in ms.
- *Fell behind*: runs that ended the sending with more than 1 s of webhooks waiting. Their latency grows with the length of the run.

| Workers | A second | Runs | Latency p50 | Latency p99 | Latency max | Ingest p50 | Ingest p99 | Sender late p99 | Fell behind | Duplicates | Missing | Not accepted | Worker restarts |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 50 | 3 | 50.4 (49.7-54.2) | 113.1 (111.8-115.1) | 134.9 (120.1-141.2) | 4.1 (3.7-4.2) | 15.0 (13.8-28.2) | 0.9 (0.8-1.0) | 0 | 0 | 0 | 0 | 0 |
| 1 | 200 | 3 | 49.3 (49.2-50.4) | 111.4 (107.2-154.6) | 141.4 (122.9-213.0) | 2.3 (2.2-2.3) | 15.8 (6.3-38.0) | 0.5 (0.5-2.4) | 0 | 0 | 0 | 0 | 0 |
| 4 | 50 | 3 | 42.9 (37.4-45.9) | 101.3 (99.6-101.3) | 120.1 (109.1-133.3) | 3.5 (3.4-3.9) | 9.1 (8.7-13.4) | 0.5 (0.5-0.6) | 0 | 0 | 0 | 0 | 0 |
| 4 | 200 | 3 | 31.6 (29.2-35.3) | 96.5 (95.8-98.0) | 120.3 (106.3-130.6) | 2.2 (2.2-2.5) | 8.0 (7.8-14.4) | 0.5 (0.5-0.5) | 0 | 0 | 0 | 0 | 0 |
