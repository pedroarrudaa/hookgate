Run on 2026-12-29T12:18:56+00:00 with `python -m harness.latency --calibrate --out <out>`.

System under test: calibration.

Machine: Apple M4 Pro, 12 logical CPUs, 24.0 GiB, macOS-15.7.7-arm64-arm-64bit-Mach-O, Python 3.13.5 (arm64). Versions: harness 63801a0, httpx 0.29.0.

Settings: rates 50 200, seconds 30, repeats 3, seed 1, sender_threads 32, receiver_keep_alive yes.

- *Latency*: from the moment a webhook was due to be sent to its first arrival at the receiver, in ms. Each figure is the median of the runs (lowest-highest).
- *Ingest*: from sending a webhook to ingest's answer, in ms.
- *Sender late*: from the moment a webhook was due to the moment it was sent, in ms.
- *Fell behind*: runs that ended the sending with more than 1 s of webhooks waiting. Their latency grows with the length of the run.

| Workers | A second | Runs | Latency p50 | Latency p99 | Latency max | Ingest p50 | Ingest p99 | Sender late p99 | Fell behind | Duplicates | Missing | Not accepted | Worker restarts |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| - | 50 | 3 | 1.1 (0.8-1.9) | 4.0 (2.9-5.9) | 21.6 (10.8-21.8) | 1.2 (0.8-2.2) | 4.0 (3.3-6.3) | 1.1 (0.6-2.3) | 0 | 0 | 0 | 0 | 0 |
| - | 200 | 3 | 0.9 (0.8-0.9) | 4.8 (3.5-166.1) | 27.3 (16.8-487.7) | 0.9 (0.8-0.9) | 4.2 (4.1-11.2) | 1.5 (1.1-121.5) | 0 | 0 | 0 | 0 | 0 |
