Run on 2026-12-12T06:13:19+00:00 with `python -m harness --system hatchet --postgres-container hookgate-postgres-1 --runs 20 --events 200 --seed 1 --out <out>`.

System under test: hatchet.

Machine: Apple M4 Pro, 12 logical CPUs, 24.0 GiB, macOS-15.7.7-x86_64-i386-64bit, Python 3.12.2 (x86_64, under Rosetta 2). Versions: harness f2c1321, hatchet-engine v0.124.3, hatchet-sdk 2.0.3, postgresql 17.12 (Debian 17.12-1.pgdg13+1).

Settings: system hatchet, execution_timeout_seconds 8, first_retry_delay_seconds 2.0, max_retry_delay_seconds 60, retries 11, silent_worker_reassigned_after_seconds 30 (fixed), message_queue postgres, trigger_attempts 1, idempotency_key_ttl_hours 24, connect_timeout 1.0, read_timeout 2.0, slots 8, events 200, rate 50.0, pause_seconds 13.0, partition_seconds 10.0, postgres_down_seconds 10.0, postgres_container hookgate-postgres-1.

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

| Fault | Runs | Acknowledged | Sender retries | Missing | Duplicates (total / max in a run) | Recovery s (median / max) | Longest wait s (median / max) | Settled s (median / max) | Fault lasted s (median / max) | Worker restarts | Tasks failed | Attempts retried | Attempts timed out | Attempts reassigned |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| none | 20 | 4000 | 0 | 0 | 0 / 0 | - | 0.0 / 0.1 | - | - | 0 | 0 | 0 | 0 | 0 |
| kill-worker | 20 | 4000 | 0 | 0 | 20 / 1 | 2.6 / 11.0 | 0.9 / 11.0 | 11.0 / 11.9 | - | 0 | 0 | 120 | 21 | 99 |
| pause-worker | 20 | 4000 | 0 | 0 | 160 / 8 | 11.2 / 12.1 | 11.2 / 12.0 | 13.1 / 13.1 | 13.0 / 13.0 | 0 | 0 | 160 | 160 | 0 |
| restart-postgres | 20 | 4000 | 180 | 0 | 24 / 3 | 21.1 / 21.8 | 8.9 / 9.6 | 21.1 / 21.8 | 10.2 / 10.2 | 0 | 0 | 182 | 24 | 158 |
| drop-after-commit | 20 | 4000 | 59 | 0 | 2 / 1 | 3.4 / 11.7 | 0.0 / 10.9 | 3.4 / 11.7 | - | 0 | 0 | 10 | 10 | 0 |
| partition | 20 | 4000 | 0 | 0 | 20 / 1 | 14.5 / 15.0 | 14.3 / 14.9 | 14.5 / 15.0 | 10.0 / 10.0 | 0 | 0 | 820 | 0 | 0 |

drop-after-commit: 660 connections were cut right after a commit (22 to 40 a run).
