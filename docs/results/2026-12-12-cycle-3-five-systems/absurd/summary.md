Run on 2026-12-12T05:46:37+00:00 with `python -m harness --system absurd --postgres-container hookgate-postgres-1 --runs 20 --events 200 --seed 1 --out <out>`.

System under test: absurd.

Machine: Apple M4 Pro, 12 logical CPUs, 24.0 GiB, macOS-15.7.7-x86_64-i386-64bit, Python 3.12.2 (x86_64, under Rosetta 2). Versions: harness f2c1321, absurd-sdk 0.5.1, absurd-schema 0.5.1, psycopg 3.3.10, postgresql 17.12 (Debian 17.12-1.pgdg13+1).

Settings: system absurd, claim_timeout_seconds 8, first_retry_delay_seconds 1.0, poll_interval 0.1, connect_timeout 1.0, read_timeout 2.0, concurrency 8, max_attempts 12, events 200, rate 50.0, pause_seconds 11.0, partition_seconds 10.0, postgres_down_seconds 10.0, postgres_container hookgate-postgres-1.

Measured from outside the system: the sender's acknowledgements and the requests the receiver counted.

- *Sender retries*: requests to ingest beyond the first per event; the sender tries again on 5xx, 429 or no answer, with the same webhook id.
- *Missing*: acknowledged events that never reached the receiver, with the state the system reports for them.
- *Duplicates*: requests beyond the first for the same event.
- *Recovery*: from the fault until every acknowledged event had arrived at least once.
- *Longest wait*: the longest any acknowledged event waited between its acknowledgement and its first arrival. Unlike recovery, it does not grow with the time the sender is still sending after the fault.
- *Settled*: from the fault until the last request of any kind, duplicates included.
- *Fault lasted*: for faults with a duration: the pause, the partition, or PostgreSQL from the start of its shutdown until it accepted connections again.
- *Worker restarts*: workers that exited on their own and were started again by the harness's supervisor, as systemd or Kubernetes would. A worker killed by the fault is not counted.
- The last columns are the system's own counts, read from its tables after each run and summed over the runs.

| Fault | Runs | Acknowledged | Sender retries | Missing | Duplicates (total / max in a run) | Recovery s (median / max) | Longest wait s (median / max) | Settled s (median / max) | Fault lasted s (median / max) | Worker restarts | Tasks failed | Runs | Claims expired |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| none | 20 | 4000 | 0 | 0 | 0 / 0 | - | 0.1 / 0.2 | - | - | 0 | 0 | 4020 | 0 |
| kill-worker | 20 | 4000 | 0 | 0 | 46 / 5 | 9.1 / 9.2 | 9.1 / 9.2 | 9.1 / 9.2 | - | 0 | 0 | 4103 | 83 |
| pause-worker | 20 | 4000 | 0 | 0 | 72 / 6 | 9.1 / 9.2 | 9.2 / 9.3 | 11.0 / 11.0 | 11.0 / 11.0 | 0 | 0 | 4111 | 91 |
| restart-postgres | 20 | 4000 | 180 | 0 | 57 / 6 | 11.7 / 11.8 | 10.2 / 10.3 | 11.7 / 11.8 | 10.2 / 10.2 | 260 | 0 | 4077 | 57 |
| drop-after-commit | 20 | 4000 | 160 | 0 | 80 / 5 | 9.8 / 9.9 | 0.8 / 0.9 | 9.8 / 9.9 | - | 20 | 0 | 4123 | 103 |
| partition | 20 | 4000 | 0 | 0 | 21 / 2 | 11.1 / 11.2 | 10.5 / 10.6 | 11.1 / 11.2 | 10.0 / 10.0 | 0 | 0 | 4841 | 0 |

drop-after-commit: 180 connections were cut right after a commit (9 to 9 a run).
