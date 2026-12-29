Run on 2026-12-29T11:58:00+00:00 with `python -m harness.latency --system absurd --out <out>`.

System under test: absurd.

Machine: Apple M4 Pro, 12 logical CPUs, 24.0 GiB, macOS-15.7.7-arm64-arm-64bit-Mach-O, Python 3.13.5 (arm64). Versions: harness 63801a0, absurd-sdk 0.5.1, absurd-schema 0.5.1, psycopg 3.3.10, postgresql 17.12 (Debian 17.12-1.pgdg13+1).

Settings: system absurd, claim_timeout_seconds 8, first_retry_delay_seconds 1.0, poll_interval 0.1, connect_timeout 1.0, read_timeout 2.0, concurrency 8, max_attempts 12, rates 50 200, seconds 30, repeats 3, seed 1, sender_threads 32, receiver_keep_alive yes, workers 1 4.

- *Latency*: from the moment a webhook was due to be sent to its first arrival at the receiver, in ms. Each figure is the median of the runs (lowest-highest).
- *Ingest*: from sending a webhook to ingest's answer, in ms.
- *Sender late*: from the moment a webhook was due to the moment it was sent, in ms.
- *Fell behind*: runs that ended the sending with more than 1 s of webhooks waiting. Their latency grows with the length of the run.

| Workers | A second | Runs | Latency p50 | Latency p99 | Latency max | Ingest p50 | Ingest p99 | Sender late p99 | Fell behind | Duplicates | Missing | Not accepted | Worker restarts |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 50 | 3 | 54.4 (53.6-57.5) | 123.0 (120.3-123.4) | 130.1 (128.9-135.4) | 3.3 (3.3-3.5) | 10.5 (10.1-11.6) | 1.2 (1.1-1.5) | 0 | 0 | 0 | 0 | 0 |
| 1 | 200 | 3 | 54.4 (53.6-57.0) | 114.8 (113.6-119.3) | 165.0 (141.3-174.0) | 1.5 (1.4-1.5) | 5.4 (5.4-6.3) | 0.8 (0.8-1.1) | 0 | 0 | 0 | 0 | 0 |
| 4 | 50 | 3 | 33.5 (30.3-37.1) | 104.6 (102.0-104.9) | 123.2 (114.0-166.6) | 3.2 (3.2-3.3) | 10.7 (9.6-11.0) | 1.1 (0.9-1.6) | 0 | 0 | 0 | 0 | 0 |
| 4 | 200 | 3 | 30.2 (29.4-31.5) | 102.1 (100.8-253.6) | 126.2 (115.5-427.0) | 1.5 (1.5-1.6) | 6.7 (4.3-32.8) | 0.9 (0.5-2.0) | 0 | 0 | 0 | 0 | 0 |
