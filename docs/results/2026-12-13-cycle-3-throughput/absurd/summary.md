Run on 2026-12-13T22:14:12+00:00 with `python -m harness.throughput --system absurd --out <out>`.

System under test: absurd.

Machine: Apple M4 Pro, 12 logical CPUs, 24.0 GiB, macOS-15.7.7-arm64-arm-64bit-Mach-O, Python 3.13.5 (arm64). Versions: harness 741ad63, absurd-sdk 0.5.1, absurd-schema 0.5.1, psycopg 3.3.10, postgresql 17.12 (Debian 17.12-1.pgdg13+1).

Settings: system absurd, claim_timeout_seconds 8, first_retry_delay_seconds 1.0, poll_interval 0.1, connect_timeout 1.0, read_timeout 2.0, concurrency 8, max_attempts 12, fill_threads 8, backlog 5000, workers 1 2 4 8, repeats 5, receiver_keep_alive yes.

- *A second*: events whose first arrival fell between the 10th and the 90th percentile of first arrivals, divided by the time between those two arrivals.
- *First* and *last arrival*: from the moment the workers were started.
- *Duplicates*: requests beyond the first for the same event.

| Workers | Runs | A second (median / min / max) | First arrival s (median) | Last arrival s (median / max) | Duplicates | Missing | Worker restarts |
|---|---|---|---|---|---|---|---|
| 1 | 5 | 315 / 299 / 349 | 0.13 | 16.3 / 16.9 | 0 | 0 | 0 |
| 2 | 5 | 676 / 671 / 682 | 0.14 | 7.6 / 7.7 | 0 | 0 | 0 |
| 4 | 5 | 969 / 952 / 1137 | 0.14 | 5.3 / 5.3 | 0 | 0 | 0 |
| 8 | 5 | 1414 / 1387 / 1613 | 0.15 | 3.7 / 3.7 | 0 | 0 | 0 |
