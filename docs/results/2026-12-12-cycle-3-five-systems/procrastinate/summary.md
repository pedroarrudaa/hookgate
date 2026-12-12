Run on 2026-12-12T04:44:59+00:00 with `python -m harness --system procrastinate --postgres-container hookgate-postgres-1 --runs 20 --events 200 --seed 1 --out <out>`.

System under test: procrastinate.

Machine: Apple M4 Pro, 12 logical CPUs, 24.0 GiB, macOS-15.7.7-x86_64-i386-64bit, Python 3.12.2 (x86_64, under Rosetta 2). Versions: harness f2c1321, procrastinate 3.12.0, psycopg 3.3.10, postgresql 17.12 (Debian 17.12-1.pgdg13+1).

Settings: system procrastinate, stalled_after_seconds 8.0, heartbeat_every_seconds 2.0, stalled_check_every_seconds 1.0, connect_timeout 1.0, read_timeout 2.0, concurrency 8, max_attempts 12, events 200, rate 50.0, pause_seconds 13.0, partition_seconds 10.0, postgres_down_seconds 10.0, postgres_container hookgate-postgres-1.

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

| Fault | Runs | Acknowledged | Sender retries | Missing | Duplicates (total / max in a run) | Recovery s (median / max) | Longest wait s (median / max) | Settled s (median / max) | Fault lasted s (median / max) | Worker restarts | Jobs failed | Job attempts |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| none | 20 | 4000 | 0 | 0 | 0 / 0 | - | 0.0 / 0.1 | - | - | 0 | 0 | 4020 |
| kill-worker | 20 | 4000 | 0 | 0 | 20 / 1 | 2.6 / 3.1 | 0.3 / 0.3 | 8.7 / 9.9 | - | 0 | 0 | 4040 |
| pause-worker | 20 | 4000 | 0 | 0 | 20 / 1 | 2.6 / 3.1 | 0.3 / 0.3 | 8.3 / 9.8 | 13.0 / 13.0 | 0 | 0 | 4040 |
| restart-postgres | 20 | 4000 | 180 | 0 | 0 / 0 | 16.3 / 17.9 | 4.7 / 6.3 | 16.3 / 17.9 | 10.2 / 10.2 | 20 | 0 | 4020 |
| drop-after-commit | 20 | 4000 | 160 | 0 | 0 / 0 | 10.5 / 10.8 | 0.9 / 1.2 | 10.5 / 10.8 | - | 20 | 0 | 4020 |
| partition | 20 | 4000 | 0 | 0 | 20 / 1 | 12.8 / 13.2 | 12.5 / 12.9 | 18.6 / 19.0 | 10.0 / 10.0 | 0 | 0 | 4840 |

drop-after-commit: 220 connections were cut right after a commit (11 to 11 a run).
