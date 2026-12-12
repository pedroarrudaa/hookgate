Run on 2026-12-12T00:03:50+00:00 with `python -m harness --runs 20 --events 200 --seed 1 --out results/cycle2-final`.

Machine: Apple M4 Pro, 12 logical CPUs, 24.0 GiB, macOS-15.7.7-x86_64-i386-64bit, Python 3.12.2 (x86_64, under Rosetta 2). Versions: hookgate 6341029-dirty, postgresql 17.12 (Debian 17.12-1.pgdg13+1).

Settings: lease_seconds 8.0, connect_timeout 1.0, read_timeout 2.0, concurrency 8, poll_interval 0.1, max_attempts 12, events 200, pause_seconds 10.0, partition_seconds 10.0, postgres_down_seconds 10.0, postgres_container hookgate-postgres-1.

Measured from outside the system: the sender's acknowledgements and the requests the receiver counted.

- *Sender retries*: requests to ingest beyond the first per event; the sender tries again on 5xx, 429 or no answer, with the same webhook id.
- *Missing*: acknowledged events that never reached the receiver, with the state the system reports for them.
- *Duplicates*: requests beyond the first for the same event.
- *Recovery*: from the fault until every acknowledged event had arrived at least once.
- *Settled*: from the fault until the last request of any kind, duplicates included.
- *Fault lasted*: for faults with a duration: the pause, the partition, or PostgreSQL from the start of its shutdown until it accepted connections again.
- *Results fenced out*: results the system refused because the worker reporting them had lost its lease (the system's own count).

| Fault | Runs | Acknowledged | Sender retries | Missing | Duplicates (total / max in a run) | Recovery s (median / max) | Settled s (median / max) | Fault lasted s (median / max) | Results fenced out |
|---|---|---|---|---|---|---|---|---|---|
| none | 20 | 4000 | 0 | 0 | 0 / 0 | - | - | - | 0 |
| kill-worker | 20 | 4000 | 0 | 0 | 140 / 8 | 0.5 / 8.1 | 8.0 / 8.1 | - | 0 |
| pause-worker | 20 | 4000 | 0 | 0 | 141 / 8 | 0.5 / 8.1 | 8.1 / 10.0 | 10.0 / 10.0 | 141 |
| restart-postgres | 20 | 4000 | 180 | 0 | 0 / 0 | 11.6 / 11.7 | 11.6 / 11.7 | 10.2 / 10.3 | 0 |
| drop-after-commit | 20 | 4000 | 160 | 0 | 0 / 0 | 9.7 / 9.9 | 9.7 / 9.9 | - | 0 |
| partition | 20 | 4000 | 0 | 0 | 22 / 2 | 14.9 / 15.1 | 14.9 / 15.1 | 10.0 / 10.0 | 0 |

drop-after-commit: 180 connections were cut right after a COMMIT (9 to 9 a run).
