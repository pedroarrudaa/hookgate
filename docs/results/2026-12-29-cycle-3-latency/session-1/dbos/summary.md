Run on 2026-12-29T10:35:33+00:00 with `python -m harness.latency --system dbos --out <out>`.

System under test: dbos.

Machine: Apple M4 Pro, 12 logical CPUs, 24.0 GiB, macOS-15.7.7-arm64-arm-64bit-Mach-O, Python 3.13.5 (arm64). Versions: harness 63801a0, dbos 3.7.0, psycopg 3.3.10, postgresql 17.12 (Debian 17.12-1.pgdg13+1).

Settings: system dbos, takeover_timeout_seconds none (recovery on restart, same executor ID), poll_interval 0.1, connect_timeout 1.0, read_timeout 2.0, concurrency 8, max_attempts 12, rates 50 200, seconds 30, repeats 3, seed 1, sender_threads 32, receiver_keep_alive yes, workers 1 4.

- *Latency*: from the moment a webhook was due to be sent to its first arrival at the receiver, in ms. Each figure is the median of the runs (lowest-highest).
- *Ingest*: from sending a webhook to ingest's answer, in ms.
- *Sender late*: from the moment a webhook was due to the moment it was sent, in ms.
- *Fell behind*: runs that ended the sending with more than 1 s of webhooks waiting. Their latency grows with the length of the run.

| Workers | A second | Runs | Latency p50 | Latency p99 | Latency max | Ingest p50 | Ingest p99 | Sender late p99 | Fell behind | Duplicates | Missing | Not accepted | Worker restarts |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 50 | 3 | 86.3 (85.6-87.5) | 218.0 (202.1-223.2) | 281.6 (238.5-297.9) | 3.7 (3.6-3.9) | 12.9 (8.9-13.0) | 0.5 (0.5-0.5) | 0 | 0 | 0 | 0 | 0 |
| 1 | 200 | 3 | 30153.8 (30127.7-30612.6) | 63173.0 (63108.8-63625.3) | 63832.6 (63746.0-64317.5) | 2.8 (2.7-2.9) | 6.9 (6.5-8.4) | 0.5 (0.5-0.5) | 3 | 0 | 0 | 0 | 0 |
| 4 | 50 | 3 | 66.7 (66.2-67.2) | 129.0 (128.5-130.9) | 145.0 (141.3-146.2) | 3.8 (3.7-3.8) | 12.9 (9.5-13.1) | 0.6 (0.5-0.6) | 0 | 0 | 0 | 0 | 0 |
| 4 | 200 | 3 | 62.6 (61.1-62.7) | 122.2 (120.3-122.5) | 141.8 (136.9-143.1) | 2.6 (2.5-2.6) | 7.8 (7.4-8.0) | 0.5 (0.5-0.5) | 0 | 0 | 0 | 0 | 0 |
