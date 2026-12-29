Run on 2026-12-29T10:24:49+00:00 with `python -m harness.latency --system procrastinate --out <out>`.

System under test: procrastinate.

Machine: Apple M4 Pro, 12 logical CPUs, 24.0 GiB, macOS-15.7.7-arm64-arm-64bit-Mach-O, Python 3.13.5 (arm64). Versions: harness 63801a0, procrastinate 3.12.0, psycopg 3.3.10, postgresql 17.12 (Debian 17.12-1.pgdg13+1).

Settings: system procrastinate, stalled_after_seconds 8.0, heartbeat_every_seconds 2.0, stalled_check_every_seconds 1.0, connect_timeout 1.0, read_timeout 2.0, concurrency 8, max_attempts 12, rates 50 200, seconds 30, repeats 3, seed 1, sender_threads 32, receiver_keep_alive yes, workers 1 4.

- *Latency*: from the moment a webhook was due to be sent to its first arrival at the receiver, in ms. Each figure is the median of the runs (lowest-highest).
- *Ingest*: from sending a webhook to ingest's answer, in ms.
- *Sender late*: from the moment a webhook was due to the moment it was sent, in ms.
- *Fell behind*: runs that ended the sending with more than 1 s of webhooks waiting. Their latency grows with the length of the run.

| Workers | A second | Runs | Latency p50 | Latency p99 | Latency max | Ingest p50 | Ingest p99 | Sender late p99 | Fell behind | Duplicates | Missing | Not accepted | Worker restarts |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 50 | 3 | 8.6 (8.5-9.1) | 25.2 (24.2-25.6) | 34.7 (34.3-43.4) | 4.2 (4.1-4.5) | 16.8 (14.9-17.0) | 0.8 (0.7-0.8) | 0 | 0 | 0 | 0 | 0 |
| 1 | 200 | 3 | 5.2 (5.2-5.4) | 18.1 (16.7-23.4) | 44.5 (40.4-66.8) | 2.2 (2.1-2.2) | 5.3 (4.7-6.2) | 0.5 (0.5-0.5) | 0 | 0 | 0 | 0 | 0 |
| 4 | 50 | 3 | 8.4 (8.3-8.7) | 23.7 (22.8-24.7) | 32.8 (28.0-52.0) | 4.1 (4.0-4.2) | 14.5 (14.4-15.6) | 0.7 (0.6-0.9) | 0 | 0 | 0 | 0 | 0 |
| 4 | 200 | 3 | 5.5 (5.4-5.6) | 40.2 (17.4-43.8) | 130.9 (72.7-132.3) | 2.6 (2.5-2.6) | 23.2 (8.6-26.0) | 0.6 (0.5-0.7) | 0 | 0 | 0 | 0 | 0 |
