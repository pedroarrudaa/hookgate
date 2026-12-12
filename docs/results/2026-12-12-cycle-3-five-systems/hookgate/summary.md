Run on 2026-12-12T04:16:42+00:00 with `python -m harness --system hookgate --postgres-container hookgate-postgres-1 --runs 20 --events 200 --seed 1 --out <out>`.

System under test: hookgate.

Machine: Apple M4 Pro, 12 logical CPUs, 24.0 GiB, macOS-15.7.7-x86_64-i386-64bit, Python 3.12.2 (x86_64, under Rosetta 2). Versions: hookgate f2c1321, postgresql 17.12 (Debian 17.12-1.pgdg13+1).

Settings: system hookgate, lease_seconds 8.0, connect_timeout 1.0, read_timeout 2.0, concurrency 8, poll_interval 0.1, max_attempts 12, events 200, rate 50.0, pause_seconds 10.0, partition_seconds 10.0, postgres_down_seconds 10.0, postgres_container hookgate-postgres-1.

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
- *Results fenced out*: results the system refused because the worker reporting them had lost its lease.

| Fault | Runs | Acknowledged | Sender retries | Missing | Duplicates (total / max in a run) | Recovery s (median / max) | Longest wait s (median / max) | Settled s (median / max) | Fault lasted s (median / max) | Worker restarts | Attempts recorded | Results fenced out |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| none | 20 | 4000 | 0 | 0 | 0 / 0 | - | 0.1 / 0.1 | - | - | 0 | 4020 | 0 |
| kill-worker | 20 | 4000 | 0 | 0 | 79 / 5 | 2.6 / 8.1 | 0.2 / 8.2 | 8.1 / 8.1 | - | 0 | 4020 | 0 |
| pause-worker | 20 | 4000 | 0 | 0 | 96 / 6 | 2.9 / 8.1 | 0.2 / 8.2 | 8.1 / 10.0 | 10.0 / 10.0 | 0 | 4116 | 96 |
| restart-postgres | 20 | 4000 | 180 | 0 | 0 / 0 | 11.6 / 11.8 | 10.2 / 10.3 | 11.6 / 11.8 | 10.2 / 10.2 | 0 | 4020 | 0 |
| drop-after-commit | 20 | 4000 | 160 | 0 | 0 / 0 | 9.7 / 9.8 | 0.1 / 0.2 | 9.7 / 9.8 | - | 0 | 4020 | 0 |
| partition | 20 | 4000 | 0 | 0 | 20 / 1 | 14.7 / 15.1 | 14.0 / 14.5 | 14.7 / 15.1 | 10.0 / 10.0 | 0 | 4840 | 0 |

drop-after-commit: 180 connections were cut right after a commit (9 to 9 a run).
