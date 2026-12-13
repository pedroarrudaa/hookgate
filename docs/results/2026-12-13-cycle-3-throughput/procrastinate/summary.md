Run on 2026-12-13T21:54:36+00:00 with `python -m harness.throughput --system procrastinate --out <out>`.

System under test: procrastinate.

Machine: Apple M4 Pro, 12 logical CPUs, 24.0 GiB, macOS-15.7.7-arm64-arm-64bit-Mach-O, Python 3.13.5 (arm64). Versions: harness 741ad63, procrastinate 3.12.0, psycopg 3.3.10, postgresql 17.12 (Debian 17.12-1.pgdg13+1).

Settings: system procrastinate, stalled_after_seconds 8.0, heartbeat_every_seconds 2.0, stalled_check_every_seconds 1.0, connect_timeout 1.0, read_timeout 2.0, concurrency 8, max_attempts 12, fill_threads 8, backlog 5000, workers 1 2 4 8, repeats 5, receiver_keep_alive yes.

- *A second*: events whose first arrival fell between the 10th and the 90th percentile of first arrivals, divided by the time between those two arrivals.
- *First* and *last arrival*: from the moment the workers were started.
- *Duplicates*: requests beyond the first for the same event.

| Workers | Runs | A second (median / min / max) | First arrival s (median) | Last arrival s (median / max) | Duplicates | Missing | Worker restarts |
|---|---|---|---|---|---|---|---|
| 1 | 5 | 469 / 373 / 482 | 0.17 | 11.0 / 13.9 | 0 | 0 | 0 |
| 2 | 5 | 680 / 618 / 763 | 0.17 | 7.7 / 8.3 | 0 | 0 | 0 |
| 4 | 5 | 1033 / 999 / 1229 | 0.18 | 5.1 / 5.2 | 0 | 0 | 0 |
| 8 | 5 | 1395 / 1359 / 1713 | 0.20 | 3.8 / 3.9 | 0 | 0 | 0 |
