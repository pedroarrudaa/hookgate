Run on 2026-12-12T05:17:02+00:00 with `python -m harness --system dbos --postgres-container hookgate-postgres-1 --runs 20 --events 200 --seed 1 --out <out>`.

System under test: dbos.

Machine: Apple M4 Pro, 12 logical CPUs, 24.0 GiB, macOS-15.7.7-x86_64-i386-64bit, Python 3.12.2 (x86_64, under Rosetta 2). Versions: harness f2c1321, dbos 3.7.0, psycopg 3.3.10, postgresql 17.12 (Debian 17.12-1.pgdg13+1).

Settings: system dbos, takeover_timeout_seconds none (recovery on restart, same executor ID), poll_interval 0.1, connect_timeout 1.0, read_timeout 2.0, concurrency 8, max_attempts 12, events 200, rate 50.0, pause_seconds 10.0, partition_seconds 10.0, postgres_down_seconds 10.0, postgres_container hookgate-postgres-1.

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

| Fault | Runs | Acknowledged | Sender retries | Missing | Duplicates (total / max in a run) | Recovery s (median / max) | Longest wait s (median / max) | Settled s (median / max) | Fault lasted s (median / max) | Worker restarts | Workflows failed | Workflows dispatched again |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| none | 20 | 4000 | 0 | 0 | 0 / 0 | - | 0.2 / 0.2 | - | - | 0 | 0 | 0 |
| kill-worker | 20 | 4000 | 0 | 0 | 88 / 6 | 2.6 / 3.1 | 0.7 / 0.8 | 2.6 / 3.1 | - | 0 | 0 | 118 |
| pause-worker | 20 | 4000 | 0 | 0 | 0 / 0 | 10.0 / 10.0 | 10.1 / 10.1 | 10.0 / 10.0 | 10.0 / 10.0 | 0 | 0 | 0 |
| restart-postgres | 20 | 4000 | 180 | 0 | 0 / 0 | 17.4 / 21.9 | 15.2 / 19.7 | 17.4 / 21.9 | 10.2 / 10.2 | 0 | 0 | 0 |
| drop-after-commit | 20 | 4000 | 20 | 0 | 0 / 0 | 2.7 / 3.4 | 0.7 / 1.0 | 2.7 / 3.4 | - | 0 | 0 | 0 |
| partition | 20 | 4000 | 0 | 0 | 23 / 2 | 14.8 / 15.5 | 13.2 / 13.2 | 14.8 / 15.5 | 10.0 / 10.0 | 0 | 0 | 0 |

drop-after-commit: 144 connections were cut right after a commit (6 to 8 a run).
