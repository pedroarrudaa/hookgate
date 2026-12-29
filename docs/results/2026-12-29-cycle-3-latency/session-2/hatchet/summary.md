Run on 2026-12-29T12:07:04+00:00 with `python -m harness.latency --system hatchet --out <out>`.

System under test: hatchet.

Machine: Apple M4 Pro, 12 logical CPUs, 24.0 GiB, macOS-15.7.7-arm64-arm-64bit-Mach-O, Python 3.13.5 (arm64). Versions: harness 63801a0, hatchet-engine v0.124.3, hatchet-sdk 2.0.3, postgresql 17.12 (Debian 17.12-1.pgdg13+1).

Settings: system hatchet, execution_timeout_seconds 8, first_retry_delay_seconds 2.0, max_retry_delay_seconds 60, retries 11, silent_worker_reassigned_after_seconds 30 (fixed), message_queue postgres, trigger_attempts 1, idempotency_key_ttl_hours 24, connect_timeout 1.0, read_timeout 2.0, slots 8, rates 50 200, seconds 30, repeats 3, seed 1, sender_threads 32, receiver_keep_alive yes, workers 1 4.

- *Latency*: from the moment a webhook was due to be sent to its first arrival at the receiver, in ms. Each figure is the median of the runs (lowest-highest).
- *Ingest*: from sending a webhook to ingest's answer, in ms.
- *Sender late*: from the moment a webhook was due to the moment it was sent, in ms.
- *Fell behind*: runs that ended the sending with more than 1 s of webhooks waiting. Their latency grows with the length of the run.

| Workers | A second | Runs | Latency p50 | Latency p99 | Latency max | Ingest p50 | Ingest p99 | Sender late p99 | Fell behind | Duplicates | Missing | Not accepted | Worker restarts |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 50 | 3 | 10.0 (9.9-10.8) | 61.9 (23.6-269.0) | 241.6 (60.4-566.0) | 8.8 (8.8-9.6) | 44.6 (21.9-122.3) | 0.8 (0.8-0.9) | 0 | 0 | 0 | 0 | 0 |
| 1 | 200 | 3 | 4668.4 (3830.3-5181.7) | 7359.4 (6997.6-7648.8) | 7411.8 (7088.4-7681.0) | 18.7 (18.5-18.7) | 82.8 (57.5-91.5) | 0.5 (0.5-0.7) | 3 | 0 | 0 | 0 | 0 |
| 4 | 50 | 3 | 10.7 (10.1-10.9) | 34.5 (34.3-58.7) | 95.1 (58.1-173.2) | 9.5 (8.9-9.6) | 31.8 (29.6-58.6) | 0.6 (0.5-0.6) | 0 | 0 | 0 | 0 | 0 |
| 4 | 200 | 3 | 25.4 (22.6-29.1) | 1093.7 (105.0-1097.7) | 1205.5 (175.5-1276.1) | 23.1 (22.1-23.2) | 149.8 (75.0-171.0) | 0.6 (0.5-202.1) | 0 | 0 | 0 | 0 | 0 |
