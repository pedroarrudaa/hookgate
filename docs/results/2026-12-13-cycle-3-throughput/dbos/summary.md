Run on 2026-12-13T22:10:01+00:00 with `python -m harness.throughput --system dbos --out <out>`.

System under test: dbos.

Machine: Apple M4 Pro, 12 logical CPUs, 24.0 GiB, macOS-15.7.7-arm64-arm-64bit-Mach-O, Python 3.13.5 (arm64). Versions: harness 741ad63, dbos 3.7.0, psycopg 3.3.10, postgresql 17.12 (Debian 17.12-1.pgdg13+1).

Settings: system dbos, takeover_timeout_seconds none (recovery on restart, same executor ID), poll_interval 0.1, connect_timeout 1.0, read_timeout 2.0, concurrency 8, max_attempts 12, fill_threads 8, backlog 5000, workers 1 2 4 8, repeats 5, receiver_keep_alive yes.

- *A second*: events whose first arrival fell between the 10th and the 90th percentile of first arrivals, divided by the time between those two arrivals.
- *First* and *last arrival*: from the moment the workers were started.
- *Duplicates*: requests beyond the first for the same event.

| Workers | Runs | A second (median / min / max) | First arrival s (median) | Last arrival s (median / max) | Duplicates | Missing | Worker restarts |
|---|---|---|---|---|---|---|---|
| 1 | 5 | 60 / 59 / 60 | 0.44 | 84.2 / 84.6 | 0 | 0 | 0 |
| 2 | 5 | 128 / 127 / 128 | 0.43 | 39.5 / 39.6 | 0 | 0 | 0 |
| 4 | 5 | 263 / 262 / 267 | 0.47 | 19.5 / 19.5 | 0 | 0 | 0 |
| 8 | 5 | 544 / 542 / 547 | 0.52 | 9.7 / 9.7 | 0 | 0 | 0 |
