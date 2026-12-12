# hookgate

[![CI](https://github.com/pedroarrudaa/hookgate/actions/workflows/ci.yml/badge.svg)](https://github.com/pedroarrudaa/hookgate/actions/workflows/ci.yml)

Webhooks get lost, duplicated and reordered. The sender retries when your server is slow, your
server is down when the sender gives up, and two copies of `invoice.paid` arrive in the wrong
order. hookgate sits in front of your receivers and makes that their problem no longer.

It verifies each inbound webhook, stores it exactly once, and delivers it to every subscribed
destination with signed requests, retries with jittered backoff, and a dead-letter state you
can replay from. The only infrastructure it needs is PostgreSQL.

> **Status: cycle 2.** Ingest, the delivery worker and the `hookgate` command work end to end
> against PostgreSQL, and a fault-injection harness measures them under five faults
> ([results](#under-failure)). Running the same harness against other PostgreSQL-backed
> systems is next; see the [roadmap](#roadmap).

## How it works

```mermaid
flowchart LR
  S[Sender] -- "POST + signature" --> I[ingest<br/>verify · dedupe]
  I -- "one transaction" --> E[(events)]
  I --> D[(deliveries)]
  W1[worker] -- "claim: FOR UPDATE SKIP LOCKED<br/>+ lease token" --> D
  W2[worker] --> D
  W1 -- "signed POST" --> R1[Receiver A]
  W2 -- "signed POST" --> R2[Receiver B]
  W1 -- "complete / fail<br/>(only with a valid token)" --> D
```

| Guarantee | Mechanism |
|---|---|
| The sender is never told "stored" before the event is stored | Ingest answers 2xx only after the commit; a storage error answers 503, so the sender retries |
| The sender's retry does not create a second event | `UNIQUE (source_id, external_id)` with `ON CONFLICT DO NOTHING` |
| An acknowledged event is never lost | Event and deliveries written in the same transaction (transactional outbox) |
| Delivered at least once, even if a worker dies | Time-limited leases; an expired lease makes the row claimable again |
| Workers never block each other or double-claim | `FOR UPDATE SKIP LOCKED` in the claim query |
| A slow worker cannot overwrite a newer result | A fresh fencing token per claim; updates require the current token |
| A result is recorded once, even when the connection breaks around the COMMIT | The worker keeps a result until it is recorded; the store recognises a result already accepted under the same token |
| A struggling receiver is not stampeded | Capped exponential backoff with full jitter |
| Only real senders get in | Standard Webhooks HMAC-SHA256, constant-time compare, ±5 min window, key rotation |

The reasoning behind each choice is in [docs/adr](docs/adr).

## Run it

You need Python 3.12 and a PostgreSQL database.

```bash
python3.12 -m venv .venv && .venv/bin/pip install -e .
export HOOKGATE_DATABASE_URL=postgresql://user:password@host:5432/hookgate

.venv/bin/hookgate migrate
.venv/bin/hookgate add-source billing        # prints the secret to give the sender
.venv/bin/hookgate add-destination billing https://example.com/hooks
                                             # prints the signing secret for the receiver
.venv/bin/hookgate serve --port 8080         # senders POST to /webhooks/billing
.venv/bin/hookgate worker                    # in another terminal; run as many as you like
```

`hookgate <command> --help` lists each command's options. The worker stops on SIGTERM or
Ctrl-C after finishing the requests it has in flight.

### What the sender gets back

| Code | Meaning |
|---|---|
| 202 | Stored: `{"event_id": 42, "duplicate": false}` |
| 200 | Already stored under this `webhook-id`: `"duplicate": true` |
| 401 | Signature, timestamp or `webhook-id` not valid |
| 404 | No such source |
| 411, 413 | No `Content-Length`, or a body over 1 MiB (`serve --max-body-bytes`) |
| 503 | Storage unavailable; retry |

### What the receiver gets

A `POST` with the original body and content type, signed in the
[Standard Webhooks](https://www.standardwebhooks.com) format with the destination's signing
secret. `webhook-id` is `evt_<event id>`, the same on every attempt: deduplicate on it, since
delivery is at least once.

| The receiver answers | hookgate |
|---|---|
| 2xx | marks the delivery delivered |
| 410 Gone | gives up at once (dead-letter) |
| anything else, a timeout or a network error | retries with backoff, up to the destination's `max_attempts` (default 12), then dead-letters |

Redirects are not followed: a 3xx counts as a failed attempt. Every attempt is signed again
with the current time, so a retry hours later still passes the receiver's timestamp check. The
worker refuses a lease shorter than the connect and read timeouts plus 5 seconds
([ADR-0002](docs/adr/0002-synchronous-ingest-and-worker.md)).

### Limits

- `Retry-After` from the receiver is not honoured yet; the backoff schedule decides.
- A receiver that sends its response headers a few bytes at a time can keep an attempt open past
  its lease. The fencing token keeps the record correct, but the event may be delivered twice.
- A worker that stops for longer than its lease (a long pause, a frozen VM) can send requests
  when it resumes, for deliveries another worker has already made. Its results are refused,
  but the receiver gets the request ([measured](#under-failure)). Deduplicate on `webhook-id`.
- Source and destination secrets are stored in plain text in the database.
- hookgate does not terminate TLS; put it behind a reverse proxy.
- No per-key ordering (cycle 4) and no dead-letter replay (cycle 5) yet.

## Under failure

A fault-injection harness ([`harness/`](harness), [ADR-0003](docs/adr/0003-fault-injection-harness.md))
measures hookgate from the outside. It starts hookgate with the `hookgate` command, sends
signed webhooks to ingest and retries them like a real sender, and counts every request that
reaches a receiver. When the receiver gets its *n*-th request (*n* drawn from the seed), it
injects one fault while deliveries are in flight:

| Fault | What happens |
|---|---|
| `kill-worker` | The only worker gets SIGKILL; a replacement starts at once |
| `pause-worker` | The worker gets SIGSTOP; a second worker starts; the first gets SIGCONT after its leases have expired |
| `restart-postgres` | The PostgreSQL server is stopped (fast shutdown), stays down for 10 s, then starts again |
| `drop-after-commit` | A proxy that reads the PostgreSQL wire protocol closes every open connection right after the server confirms its next COMMIT |
| `partition` | A proxy between the worker and the receiver drops everything for 10 s, then lets new connections through |

Results, 20 runs per fault and 200 webhooks per run, so 4,000 acknowledged events per fault:

| Fault | Lost | Duplicate requests (total / most in a run) | Recovery s (median / max) | Sender retries |
|---|---|---|---|---|
| none | 0 | 0 / 0 | - | 0 |
| `kill-worker` | 0 | 140 / 8 | 0.5 / 8.1 | 0 |
| `pause-worker` | 0 | 141 / 8 | 0.5 / 8.1 | 0 |
| `restart-postgres` | 0 | 0 / 0 | 11.6 / 11.7 | 180 |
| `drop-after-commit` | 0 | 0 / 0 | 9.7 / 9.9 | 160 |
| `partition` | 0 | 22 / 2 | 14.9 / 15.1 | 0 |

*Lost*: acknowledged by ingest, never received. *Duplicate requests*: requests beyond the
first for the same event; no event arrived more than twice. *Recovery*: from the fault until
every acknowledged event had arrived at least once.

Run on 2026-12-12 (UTC) with `python -m harness --runs 20 --events 200 --seed 1`, in 25
minutes, on an Apple M4 Pro (12 logical CPUs, 24 GiB, macOS 15.7) with Python 3.12.2 (an
x86_64 build, under Rosetta 2) and PostgreSQL 17.12 in Docker. hookgate was at `6341029`; the
report says `6341029-dirty` because this README, the changelog and ADR-0003 were being edited
during the run, and no code differed. Settings: lease 8 s, connect timeout 1 s, read timeout
2 s, 8 requests in flight per worker. The summary, the settings and the raw timeline of every
run are in [docs/results/2026-12-12-cycle-2](docs/results/2026-12-12-cycle-2).

What the numbers say:

- **Nothing acknowledged was lost**, under any fault, in 120 runs.
- **Duplicates are what at-least-once costs**, and each one is a request the receiver got
  while hookgate could not record the answer: the requests in flight when a worker was killed
  or paused (up to 8, the worker's concurrency), or the ones the receiver had already answered
  when the partition began (1 or 2). Deduplicate on `webhook-id`.
- **A crash costs at most one lease.** After `kill-worker`, every event had arrived within
  0.7 s in 14 of 20 runs. In the other 6 it took 8.0 to 8.1 s: the killed worker had claimed
  deliveries it had not sent yet, and they waited for the lease to expire (8 s here, 60 s by
  default).
- **A paused worker can still send after losing its lease.** In 8 of 20 `pause-worker` runs
  the paused worker, once resumed, sent 1 to 5 requests for deliveries a second worker had
  already made, 24 in all. Fencing kept the record right (141 late results refused), but it
  cannot recall a request already on the wire.
- **`restart-postgres` found two bugs in the worker, both fixed.** After an outage longer
  than the lease, the worker claimed its own deliveries again and sent them before recording
  the answers it held; and when the server shut down while a result was being recorded, the
  result was dropped and the delivery sent again. The worker now records first, keeps a result until it is recorded, and
  the store recognises a result recorded twice.
- **`drop-after-commit` is the ambiguous commit.** Ingest answered 503 for events it had in
  fact stored, and the sender's retry got 200 as a duplicate: the receiver got every event
  exactly once. The 9.7 s recovery is the sender's: its next event met each of ingest's 8
  connections in turn, each cut after its next COMMIT, and waited out 8 retries.
- **After a 10 s `partition`,** delivery resumes with the next retry, 4 to 5 s after the
  partition ends (full-jitter backoff).

### Next to Procrastinate

The same harness runs other systems built on PostgreSQL
([ADR-0004](docs/adr/0004-other-systems-under-the-harness.md)). The first is [Procrastinate](https://github.com/procrastinate-org/procrastinate) 3.12.0, a
Python task queue. Each system gets a small app written from its own documentation
([`harness/apps/procrastinate`](harness/apps/procrastinate)), runs in its own virtual
environment, and keeps hookgate's ingest contract: signature checked, webhook id stored once,
2xx only after the commit. Workers run under a supervisor that restarts any worker that exits on
its own, as systemd or Kubernetes would, and counts it. The sender keeps a fixed rate, so a
fault lands at the same point of the workload for both systems.

Results, 20 runs per fault, 200 webhooks per run sent at 50 a second, so 4,000 acknowledged
events per fault and system:

| Fault | System | Lost | Duplicate requests (total / most in a run) | Longest wait s (median / max) | Worker restarts |
|---|---|---|---|---|---|
| none | hookgate | 0 | 0 / 0 | 0.2 / 0.2 | 0 |
| | Procrastinate | 0 | 0 / 0 | 0.2 / 0.3 | 0 |
| `kill-worker` | hookgate | 0 | 88 / 6 | 0.2 / 8.2 | 0 |
| | Procrastinate | 0 | 20 / 1 | 0.3 / 0.3 | 0 |
| `pause-worker` | hookgate | 0 | 87 / 6 | 0.2 / 8.2 | 0 |
| | Procrastinate | 0 | 20 / 1 | 0.3 / 0.3 | 0 |
| `restart-postgres` | hookgate | 0 | 0 / 0 | 10.2 / 10.3 | 0 |
| | Procrastinate | 0 | 0 / 0 | 4.8 / 16.0 | 20 |
| `drop-after-commit` | hookgate | 0 | 0 / 0 | 0.2 / 0.2 | 0 |
| | Procrastinate | 0 | 0 / 0 | 0.8 / 1.1 | 20 |
| `partition` | hookgate | 0 | 22 / 2 | 14.2 / 14.5 | 0 |
| | Procrastinate | 0 | 20 / 1 | 12.6 / 12.8 | 0 |

*Longest wait*: the longest any acknowledged event waited between its acknowledgement and its
first arrival. *Worker restarts*: workers that exited on their own and were started again by
the supervisor; a worker killed by the fault is not counted.

Run on 2026-12-12 (UTC) with `python -m harness --system procrastinate --runs 20 --events 200
--seed 1` (31 minutes) and the same with `--system hookgate` (28 minutes), both with
`--postgres-container` and an output folder, on the machine above. The harness and hookgate were
at `e8ba8a7`; Procrastinate 3.12.0 with psycopg 3.3.10; PostgreSQL 17.12. Settings: hookgate's
lease 8 s; for Procrastinate, a job counts as stalled after 8 s without its worker's heartbeat
(default 30 s), the heartbeat every 2 s, and a periodic task retries stalled jobs every second.
Both: connect timeout 1 s, read timeout 2 s, 8 jobs at once per worker, 12 attempts. The pause
lasts the time each system may take to notice a silent worker, plus 2 s: 10 s for hookgate, 13 s
for Procrastinate. Summaries and raw timelines are in
[docs/results/2026-12-12-cycle-3-procrastinate](docs/results/2026-12-12-cycle-3-procrastinate).

What the numbers say:

- **Neither system lost an acknowledged event**, in 240 runs.
- **Duplicates follow what is in flight when the fault hits.** hookgate's worker polls every
  0.1 s and sends what is due in one batch, and a kill or pause cost 1 to 6 duplicates a run.
  Procrastinate starts each job when PostgreSQL notifies it; at 50 a second it had one job in
  flight, and each kill or pause cost exactly one. Both resend whatever the receiver got but
  the worker could not record.
- **hookgate's batches also wait out a lease.** In 3 of 20 `kill-worker` runs and 7 of 20
  `pause-worker` runs, hookgate's worker had claimed deliveries it had not sent yet, and they
  waited for the 8 s lease. Procrastinate claims a job only when it starts it: no event waited
  more than 0.3 s.
- **A paused hookgate worker still sends late copies.** After SIGCONT it sent 16 requests in 7
  of 20 runs for deliveries already made; fencing refused its 87 late results.
  Procrastinate's paused worker sent nothing late: its one job had already been answered.
- **Procrastinate's worker exits when it loses the database,** once in each `restart-postgres`
  and `drop-after-commit` run, and the supervisor started it again
  ([procrastinate#1523](https://github.com/procrastinate-org/procrastinate/issues/1523)). Run
  without something that restarts it, delivery stops.
- **After PostgreSQL came back, Procrastinate's first delivery came 4.4 to 6.4 s later (median
  5.0), hookgate's 0.0 to 1.1 s later.** Procrastinate's worker waits to record its jobs
  before it exits, and its connection pool retries after 1, 2, 4 and 8 s. The worker log is
  consistent with that: four connections, each failing once while the server shut down and
  three times while it was down. hookgate's longest wait is longer here (10.2 s): it polls, so
  an event committed as the server was stopping waited out the outage. That happened to
  Procrastinate in one run, its 16.0 s.
- **Recovering a dead worker's jobs is left to the user in Procrastinate.** Its documentation
  gives the periodic task to write; without it, the killed worker's job would stay in `doing`.

The table under "Under failure" above was measured before the sender kept a fixed rate; to send
that workload again, add `--rate 0`.

Run it yourself. The server named by `--postgres-container` is stopped and started, so use one
kept for testing:

```bash
docker compose up -d --wait
export HOOKGATE_HARNESS_DATABASE_URL=postgresql://hookgate:hookgate@127.0.0.1:54329/hookgate_test
.venv/bin/python -m harness --postgres-container "$(docker compose ps -q postgres)" --runs 20
.venv/bin/python -m harness --system procrastinate --postgres-container "$(docker compose ps -q postgres)" --runs 20
```

The first run with `--system procrastinate` builds its environment in
`harness/apps/procrastinate/.venv`; `--prepare` builds it without running anything.

## Run the tests

```bash
docker compose up -d --wait
python3.12 -m venv .venv && .venv/bin/pip install -e ".[dev]"
HOOKGATE_TEST_DATABASE_URL=postgresql://hookgate:hookgate@127.0.0.1:54329/hookgate_test .venv/bin/pytest
```

The database tests run against a real PostgreSQL, including the concurrency cases (eight
workers racing for the same 300 deliveries; eight senders racing with the same webhook id).
The worker tests deliver to a real HTTP receiver on localhost that answers with scripted
status codes and delays.
Without `HOOKGATE_TEST_DATABASE_URL` they are skipped and only the pure-logic tests run.
The harness tests start real hookgate processes and inject each fault once. The one that
stops and starts PostgreSQL runs only when told which container to use:
`HOOKGATE_TEST_POSTGRES_CONTAINER="$(docker compose ps -q postgres)"`. The Procrastinate
tests run once its environment exists:
`.venv/bin/python -m harness --system procrastinate --prepare`.

## Roadmap

Each cycle is one feature with its tests.

- [x] **0.** Signatures, retry schedule, PostgreSQL queue (ingest, claim, complete, fail, reap)
- [x] **1.** HTTP ingest endpoint and a delivery worker (timeouts, which status codes retry)
- [x] **2.** Fault-injection harness: one workload (each job makes one HTTP call to a receiver
      that counts what it gets) and five faults: kill the worker mid-delivery, restart
      PostgreSQL, drop the connection right after a commit, partition the worker from the
      receiver, and let a lease expire while the worker is paused. Run against hookgate and
      report acknowledged work lost, duplicate deliveries, stuck items and recovery time
- [ ] **3.** The same harness against other PostgreSQL-backed queues and durable-execution
      engines (DBOS, Absurd, Procrastinate, Hatchet in PostgreSQL-only mode), plus throughput
      and p99 latency versus worker count, with versions, hardware, seeds and raw data. Bugs
      found are reported upstream
- [ ] **4.** Per-key ordering (FIFO per destination and ordering key), with its throughput
      cost, checked under the same faults
- [ ] **5.** Dead-letter replay and an admin API
- [ ] **6.** Demo: one command that runs a sender, hookgate and a flaky receiver

## Use it in your company

I set this up for companies as an independent consultant. Contact details are on my
[GitHub profile](https://github.com/pedroarrudaa).

## License

MIT
