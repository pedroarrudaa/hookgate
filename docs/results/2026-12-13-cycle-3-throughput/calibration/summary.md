Run on 2026-12-13T21:46:53+00:00 with `python -m harness.throughput --calibrate --backlog 20000 --out <out>`.

System under test: calibration.

Machine: Apple M4 Pro, 12 logical CPUs, 24.0 GiB, macOS-15.7.7-arm64-arm-64bit-Mach-O, Python 3.13.5 (arm64). Versions: harness 741ad63, httpx 0.29.0.

Settings: client_threads 8, backlog 20000, workers 1 2 4 8, repeats 5, receiver_keep_alive yes.

- *A second*: events whose first arrival fell between the 10th and the 90th percentile of first arrivals, divided by the time between those two arrivals.
- *First* and *last arrival*: from the moment the workers were started.
- *Duplicates*: requests beyond the first for the same event.

| Clients | Runs | A second (median / min / max) | First arrival s (median) | Last arrival s (median / max) | Duplicates | Missing | Worker restarts |
|---|---|---|---|---|---|---|---|
| 1 | 5 | 2803 / 2778 / 2947 | 0.12 | 7.3 / 7.3 | 0 | 0 | 0 |
| 2 | 5 | 4924 / 4870 / 5060 | 0.12 | 4.3 / 4.3 | 0 | 0 | 0 |
| 4 | 5 | 8218 / 8124 / 8447 | 0.13 | 2.6 / 2.7 | 0 | 0 | 0 |
| 8 | 5 | 12167 / 11526 / 13966 | 0.14 | 1.8 / 1.9 | 0 | 0 | 0 |
