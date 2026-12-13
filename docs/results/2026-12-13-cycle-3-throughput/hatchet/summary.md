Run on 2026-12-13T22:28:19+00:00 with `python -m harness.throughput --system hatchet --out <out>`.

System under test: hatchet.

Machine: Apple M4 Pro, 12 logical CPUs, 24.0 GiB, macOS-15.7.7-arm64-arm-64bit-Mach-O, Python 3.13.5 (arm64). Versions: harness 741ad63, hatchet-engine v0.124.3, hatchet-sdk 2.0.3, postgresql 17.12 (Debian 17.12-1.pgdg13+1).

Settings: system hatchet, execution_timeout_seconds 8, first_retry_delay_seconds 2.0, max_retry_delay_seconds 60, retries 11, silent_worker_reassigned_after_seconds 30 (fixed), message_queue postgres, trigger_attempts 1, idempotency_key_ttl_hours 24, connect_timeout 1.0, read_timeout 2.0, slots 8, fill_threads 8, backlog 5000, workers 1 2 4 8, repeats 5, receiver_keep_alive yes.

- *A second*: events whose first arrival fell between the 10th and the 90th percentile of first arrivals, divided by the time between those two arrivals.
- *First* and *last arrival*: from the moment the workers were started.
- *Duplicates*: requests beyond the first for the same event.

| Workers | Runs | A second (median / min / max) | First arrival s (median) | Last arrival s (median / max) | Duplicates | Missing | Worker restarts |
|---|---|---|---|---|---|---|---|
| 1 | 5 | 230 / 226 / 233 | 0.72 | 22.3 / 22.8 | 0 | 0 | 0 |
| 2 | 5 | 299 / 288 / 304 | 0.76 | 17.8 / 18.6 | 0 | 0 | 0 |
| 4 | 5 | 381 / 368 / 395 | 0.82 | 14.4 / 14.7 | 0 | 0 | 0 |
| 8 | 5 | 493 / 461 / 500 | 0.97 | 11.4 / 12.1 | 0 | 0 | 0 |
