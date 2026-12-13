Run on 2026-12-13T21:50:17+00:00 with `python -m harness.throughput --system hookgate --out <out>`.

System under test: hookgate.

Machine: Apple M4 Pro, 12 logical CPUs, 24.0 GiB, macOS-15.7.7-arm64-arm-64bit-Mach-O, Python 3.13.5 (arm64). Versions: hookgate 741ad63, postgresql 17.12 (Debian 17.12-1.pgdg13+1).

Settings: system hookgate, lease_seconds 8.0, connect_timeout 1.0, read_timeout 2.0, concurrency 8, poll_interval 0.1, max_attempts 12, fill_threads 8, backlog 5000, workers 1 2 4 8, repeats 5, receiver_keep_alive yes.

- *A second*: events whose first arrival fell between the 10th and the 90th percentile of first arrivals, divided by the time between those two arrivals.
- *First* and *last arrival*: from the moment the workers were started.
- *Duplicates*: requests beyond the first for the same event.

| Workers | Runs | A second (median / min / max) | First arrival s (median) | Last arrival s (median / max) | Duplicates | Missing | Worker restarts |
|---|---|---|---|---|---|---|---|
| 1 | 5 | 767 / 759 / 795 | 0.13 | 6.6 / 6.8 | 0 | 0 | 0 |
| 2 | 5 | 1135 / 1062 / 1187 | 0.13 | 4.6 / 4.9 | 0 | 0 | 0 |
| 4 | 5 | 1589 / 1458 / 1773 | 0.14 | 3.3 / 3.6 | 0 | 0 | 0 |
| 8 | 5 | 2191 / 2169 / 2530 | 0.16 | 2.4 / 2.5 | 0 | 0 | 0 |
