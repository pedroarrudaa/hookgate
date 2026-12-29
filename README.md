# hookgate

[![CI](https://github.com/pedroarrudaa/hookgate/actions/workflows/ci.yml/badge.svg)](https://github.com/pedroarrudaa/hookgate/actions/workflows/ci.yml)

Webhooks get lost, duplicated and reordered. The sender retries when your server is slow, your
server is down when the sender gives up, and two copies of `invoice.paid` arrive in the wrong
order. hookgate sits in front of your receivers: it stores each webhook once, however often
the sender retries, and retries each delivery until your receiver accepts it or its attempts
run out. Ordering is on the [roadmap](#roadmap).

It verifies each inbound webhook and delivers it to every subscribed destination with signed
requests, backing off with jitter between tries. A delivery that runs out of attempts is kept in a
dead-letter state; replaying it is on the roadmap too. The only infrastructure it needs is
PostgreSQL.

> **Status: cycle 3.** Ingest, the delivery worker and the `hookgate` command work end to end
> against PostgreSQL, and a fault-injection harness measures them under five faults
> ([results](#under-failure)), next to Procrastinate, DBOS, Absurd and Hatchet
> ([results](#next-to-four-other-systems)), and their throughput by worker count
> ([results](#throughput-by-worker-count)) and latency at a fixed rate
> ([results](#latency-at-a-fixed-rate)). What comes next is in the [roadmap](#roadmap).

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
- Source and destination secrets are stored in plain text in the database (cycle 7).
- Destination URLs are not checked against private addresses; only the operator registers
  them, with the `hookgate` command (cycle 5).
- Finished deliveries and events stay in the database for good (cycle 8).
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
| `drop-after-commit` | A proxy that reads the PostgreSQL wire protocol closes every open connection right after the server confirms its next commit: an explicit COMMIT, or a statement committed on its own in autocommit mode |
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

### Next to four other systems

The same harness runs other systems built on PostgreSQL
([ADR-0004](docs/adr/0004-other-systems-under-the-harness.md)):
[Procrastinate](https://github.com/procrastinate-org/procrastinate), a Python task queue;
[DBOS](https://github.com/dbos-inc/dbos-transact-py) and
[Absurd](https://github.com/earendil-works/absurd), durable execution in a library; and
[Hatchet](https://github.com/hatchet-dev/hatchet), a durable task engine run here with
PostgreSQL as its only dependency. Each system gets a small app written from its own
documentation ([`harness/apps/`](harness/apps)), runs in its own virtual environment, and
keeps hookgate's ingest contract: signature checked, webhook id stored once, 2xx only after
the commit, 503 when storage fails. Workers run under a supervisor that restarts any worker
that exits on its own, as systemd or Kubernetes would, and counts it. The sender keeps a fixed
rate, so a fault lands at the same point of the workload for every system.

Results, 20 runs per fault, 200 webhooks per run sent at 50 a second, so 4,000 acknowledged
events per fault and system. **No system lost an acknowledged event**, under any fault, in
600 runs.

Duplicate requests (total / most in a run):

| Fault | hookgate | Procrastinate | DBOS | Absurd | Hatchet |
|---|---|---|---|---|---|
| none | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| `kill-worker` | 79 / 5 | 20 / 1 | 88 / 6 | 46 / 5 | 20 / 1 |
| `pause-worker` | 96 / 6 | 20 / 1 | 0 / 0 | 72 / 6 | 160 / 8 |
| `restart-postgres` | 0 / 0 | 0 / 0 | 0 / 0 | 57 / 6 | 24 / 3 |
| `drop-after-commit` | 0 / 0 | 0 / 0 | 0 / 0 | 80 / 5 | 2 / 1 |
| `partition` | 20 / 1 | 20 / 1 | 23 / 2 | 21 / 2 | 20 / 1 |

Longest wait, seconds (median / max over the 20 runs):

| Fault | hookgate | Procrastinate | DBOS | Absurd | Hatchet |
|---|---|---|---|---|---|
| none | 0.1 / 0.1 | 0.0 / 0.1 | 0.2 / 0.2 | 0.1 / 0.2 | 0.0 / 0.1 |
| `kill-worker` | 0.2 / 8.2 | 0.3 / 0.3 | 0.7 / 0.8 | 9.1 / 9.2 | 0.9 / 11.0 |
| `pause-worker` | 0.2 / 8.2 | 0.3 / 0.3 | 10.1 / 10.1 | 9.2 / 9.3 | 11.2 / 12.0 |
| `restart-postgres` | 10.2 / 10.3 | 4.7 / 6.3 | 15.2 / 19.7 | 10.2 / 10.3 | 8.9 / 9.6 |
| `drop-after-commit` | 0.1 / 0.2 | 0.9 / 1.2 | 0.7 / 1.0 | 0.8 / 0.9 | 0.0 / 10.9 |
| `partition` | 14.0 / 14.5 | 12.5 / 12.9 | 13.2 / 13.2 | 10.5 / 10.6 | 14.3 / 14.9 |

*Duplicate requests*: requests beyond the first for the same event. *Longest wait*: the
longest any acknowledged event waited between its acknowledgement and its first arrival.
Workers that exited on their own and were started again by the supervisor: Procrastinate 20 in
`restart-postgres` and 20 in `drop-after-commit`, Absurd 260 and 20, the others none. A worker
killed by the fault is not counted.

Run on 2026-12-12 (UTC) with `python -m harness --system <system> --postgres-container <id>
--runs 20 --events 200 --seed 1 --out <folder>`, one system after another, 2 h 39 min in all
(hookgate 28 min, Procrastinate 32, DBOS 30, Absurd 27, Hatchet 42), on the machine above. The
harness was at `f2c1321` for every system, with no local changes. Versions: Procrastinate
3.12.0; DBOS 3.7.0; Absurd 0.5.1 (SDK and schema); Hatchet engine v0.124.3 (the `hatchet-lite`
image, in Docker) with hatchet-sdk 2.0.3; psycopg 3.3.10; PostgreSQL 17.12. Every system's
timeout for giving up on a silent worker is set as close to 8 s as it allows; the defaults are
in brackets:

- hookgate: lease 8 s (60 s).
- Procrastinate: a job counts as stalled after 8 s without its worker's heartbeat (30 s), the
  heartbeat every 2 s (10 s), and a periodic task retries stalled jobs every second (none).
- DBOS: no setting; a worker's workflows are recovered when a worker starts with the same
  executor id, which the supervisor and the `kill-worker` replacement do.
- Absurd: claim timeout 8 s (120 s), first retry after 1 s.
- Hatchet: execution timeout 8 s (60 s), first retry after 2 s, 11 retries; the engine
  reassigns a silent worker's tasks after a fixed 30 s, which cannot be set.

All: connect timeout 1 s, read timeout 2 s, 8 jobs at once per worker, 12 attempts. The pause
lasts the time each system may take to notice a silent worker, plus 2 s: 10 s for hookgate,
11 s for Absurd, 13 s for Procrastinate and Hatchet; DBOS, which does not take work from a
silent worker, gets hookgate's 10 s. DBOS, Absurd and Hatchet hand back the existing run when
the same webhook id comes again, and the Python SDKs of DBOS and Absurd do not say whether it
was a repeat, so these three ingests answer 202 to both; hookgate and Procrastinate answer 200
to the repeat. Summaries, settings and the raw timeline of every run
are in [docs/results/2026-12-12-cycle-3-five-systems](docs/results/2026-12-12-cycle-3-five-systems). In these runs
every app but hookgate's made a new HTTP client for each delivery; they now reuse one per
worker, as hookgate does ([throughput](#throughput-by-worker-count)).

What the numbers say:

- **How a system notices a dead worker sets the wait.** Procrastinate claims a job only when it
  starts it, had one job in flight at 50 a second, and no event waited more than 0.3 s after a
  kill or a pause. hookgate, Absurd and Hatchet's paused worker hold claimed work until a
  timeout: an event waited 8 to 12 s in 4 of 20 `kill-worker` runs for hookgate and 11 for
  Absurd, and in 8 of 20 `pause-worker` runs for hookgate, 11 for Absurd and all 20 for
  Hatchet. A killed Hatchet worker's tasks were reassigned (99 attempts) and waited for the
  timeout in 1 run of 20.
- **DBOS does not take work from a worker that is alive but silent.** A paused worker's
  workflows waited for it: 15 of 20 `pause-worker` runs had an event wait the whole 10 s pause,
  with no duplicates. A killed worker's replacement starts with the same executor id and
  recovers its workflows at once (0.8 s at most), at the cost of the most duplicates, 88.
- **A paused worker sends late copies after it resumes.** hookgate's sent 12 in 8 of 20 runs,
  and fencing refused its 96 late results. Hatchet's sent 140, 7 in every run, for tasks that
  had already timed out and run again on the other worker. Procrastinate's had nothing left to
  send, and DBOS's was the only one running its workflows.
- **Two workers exit when they lose the database.** Procrastinate's, once in each
  `restart-postgres` and `drop-after-commit` run
  ([procrastinate#1523](https://github.com/procrastinate-org/procrastinate/issues/1523)).
  Absurd's exits on the first database error, and while the server is down each restart fails
  too: 13 restarts in each `restart-postgres` run, once in each `drop-after-commit` run. The
  tasks it held ran again once their claims expired (57 and 103 claims), and those it had
  already sent are Absurd's 57 and 80 duplicates under these faults. Run without something that restarts them, delivery stops.
- **DBOS was the slowest back after PostgreSQL restarted:** an event waited up to 19.7 s for an
  outage of 10.2 s. hookgate and Absurd poll, so an event committed as the server was stopping
  waited out the outage (10.2 s).
- **Hatchet keeps more connections, so `drop-after-commit` cut more of them** (22 to 40 a run,
  against 6 to 11 for the others). In 8 of 20 runs an event did not arrive until its task had
  timed out and run again, 8.6 to 10.9 s after its acknowledgement.
- **Hatchet must know a workflow before it is triggered.** While the adapter was being written,
  triggers sent before any worker had registered the workflow got a run id back, and no run was
  ever created. The adapter registers the workflow before ingest takes traffic
  ([`register.py`](harness/apps/hatchet/register.py)). To be reported upstream with a minimal
  reproduction.
- **Recovering a dead worker's jobs is left to the user in Procrastinate.** Its documentation
  gives the periodic task to write; without it, the killed worker's job would stay in `doing`.

The earlier two-system results, hookgate and Procrastinate at `e8ba8a7`, are in
[docs/results/2026-12-12-cycle-3-procrastinate](docs/results/2026-12-12-cycle-3-procrastinate).
The table under "Under failure" above was measured before the sender kept a fixed rate; to send
that workload again, add `--rate 0`.

Run it yourself. The server named by `--postgres-container` is stopped and started, so use one
kept for testing:

```bash
docker compose up -d --wait
export HOOKGATE_HARNESS_DATABASE_URL=postgresql://hookgate:hookgate@127.0.0.1:54329/hookgate_test
for system in hookgate procrastinate dbos absurd hatchet; do
  .venv/bin/python -m harness --system "$system" --postgres-container "$(docker compose ps -q postgres)" --runs 20
done
```

The first run of each system builds its environment in `harness/apps/<system>/.venv`;
`--prepare` builds it without running anything. Hatchet also starts its engine in Docker, from
the `hatchet-lite` image.

### Throughput by worker count

How fast each system delivers when work is waiting
([ADR-0005](docs/adr/0005-throughput-by-worker-count.md)). With no worker running, ingest
accepts 5,000 webhooks. Then 1, 2, 4 or 8 workers start at once, each running up to 8
deliveries at a time, and the receiver records when each event first arrives. Throughput is
read between the 10th and the 90th percentile of first arrivals, which leaves out the workers'
start-up. Each point is 5 drains, each on a fresh database (and, for Hatchet, a fresh engine).
The receiver keeps connections open, as most real receivers do, and every app reuses one HTTP
client per worker.

Deliveries a second, median of 5 drains (lowest–highest):

| Workers | Harness alone | hookgate | Procrastinate | DBOS | Absurd | Hatchet |
|---|---|---|---|---|---|---|
| 1 | 2,803 | 767 (759–795) | 469 (373–482) | 60 (59–60) | 315 (299–349) | 230 (226–233) |
| 2 | 4,924 | 1,135 (1,062–1,187) | 680 (618–763) | 128 (127–128) | 676 (671–682) | 299 (288–304) |
| 4 | 8,218 | 1,589 (1,458–1,773) | 1,033 (999–1,229) | 263 (262–267) | 969 (952–1,137) | 381 (368–395) |
| 8 | 12,167 | 2,191 (2,169–2,530) | 1,395 (1,359–1,713) | 544 (542–547) | 1,414 (1,387–1,613) | 493 (461–500) |

*Harness alone*: 1, 2, 4 or 8 client processes of 8 threads each, posting straight to the
receiver, 20,000 requests a run: the most the harness can count with that many workers. Every
system stayed under 28 % of it, so the limits measured are the systems', not the harness's.
Nothing was lost or delivered twice in the 100 drains (500,000 events).

Run on 2026-12-13 (UTC) with `python -m harness.throughput --system <system> --out <folder>`
for each system (by default 1, 2, 4 and 8 workers, a backlog of 5,000, 5 drains each) and
`python -m harness.throughput --calibrate --backlog 20000 --out <folder>`, one after another
under `caffeinate`, 43 minutes in all. Same machine as above, now with Python 3.13.5 built for
arm64 (not under Rosetta). The harness was at `741ad63` with no local changes; the raw data
was rewritten one point to a line by `f4f3b2a`, with the same values. Versions and settings as
in the fault runs; hookgate, DBOS and Absurd poll every 0.1 s. A harness check refuses any
point during which the machine slept: a first attempt ran on a laptop asleep with its lid
closed, and its numbers looked plausible. Summaries and every arrival are in
[docs/results/2026-12-13-cycle-3-throughput](docs/results/2026-12-13-cycle-3-throughput).

What the numbers say:

- **hookgate delivered the most at every worker count:** 767 a second with one worker, 2,191
  with eight. Procrastinate and Absurd came next, with 1,395 and 1,414 a second with eight.
- **DBOS is bound by how often it reads its queue.** Before every read, a DBOS worker waits its
  polling interval, and each read takes at most as many workflows as the worker has free slots
  (`queue_worker_thread` in `dbos/_queue.py`, 3.7.0): 8 every 0.1 s here, so at most 80 a
  second. It delivered 60 a second per worker, and grew in step with the workers, to 544 with
  eight. With DBOS's default interval of 1 s, the same code allows at most 8 a second per
  worker; that was not measured.
- **Hatchet grew least with more workers:** 230 a second with one, 493 with eight. Its first
  delivery came 0.7 to 1.0 s after the workers started (median per worker count), against 0.1
  to 0.5 s for the others. Here one `hatchet-lite` container runs the whole engine; a
  deployment that runs its parts apart was not measured.
- **The same point moved by up to 15 % between sessions.** hookgate with one worker gave 665 a
  second in a run earlier the same day, with the machine awake and only the sleep check missing
  from the code; here, 767. Compare systems measured in one session, as in this table.

Limits: everything ran on one machine (PostgreSQL in Docker, the workers, the receiver), so
these numbers compare the systems with each other there, not with production capacity. Where
each system spends its time was not profiled. A drain leaves ingest out: how fast each ingest
filled the backlog is in the raw data, not compared.

Run it yourself:

```bash
.venv/bin/python -m harness.throughput --calibrate --backlog 20000
for system in hookgate procrastinate dbos absurd hatchet; do
  .venv/bin/python -m harness.throughput --system "$system"
done
```

### Latency at a fixed rate

How long one webhook takes to arrive when little is waiting, which is how a gateway spends most
of its life ([ADR-0006](docs/adr/0006-latency-at-a-fixed-rate.md)). A sender posts 50 or 200
webhooks a second for 30 s, at random moments drawn before the run and the same for every
system, whether or not the earlier ones were answered. Latency runs from the moment a webhook
was due to be sent to its first arrival at the receiver, so it includes ingest.

p50 / p99 in ms, medians of the runs (6 runs for hookgate, 3 for the others):

| Workers | A second | hookgate | Procrastinate | DBOS | Absurd | Hatchet |
|---|---|---|---|---|---|---|
| 1 | 50 | 51 / 113 | 8.6 / 25 | 86 / 218 | 54 / 123 | 10 / 62 |
| 1 | 200 | 50 / 108 | 5.2 / 18 | fell behind | 54 / 115 | fell behind |
| 4 | 50 | 40 / 101 | 8.4 / 24 | 67 / 129 | 33 / 105 | 11 / 35 |
| 4 | 200 | 33 / 96 | 5.5 / 40 | 63 / 122 | 30 / 102 | 25 / 1,094 |

*Fell behind*: when the sending ended, more than one second of webhooks was still waiting, in
every run (about 3,950 for DBOS and 1,370 to 1,480 for Hatchet). Their latency grows for as long
as the run lasts, so it is not a number to compare. The harness alone, with the sender posting
straight to the receiver, has a p50 of 1 ms and a p99 of 5 ms (medians of 6 runs at each rate; one
of the 12 had a p99 of 166 ms). Nothing was lost or delivered
twice in the 72 runs (270,000 webhooks).

What the numbers say:

- **hookgate is not the fastest here; Procrastinate is,** by 5 to 10 times at the median. A
  Procrastinate worker is told about new work through PostgreSQL's LISTEN/NOTIFY. A hookgate
  worker looks for it every 0.1 s, so a webhook that finds the queue empty waits 50 ms on
  average for the next look. hookgate delivered the most in the
  [drains](#throughput-by-worker-count), where work is always waiting.
- **hookgate, DBOS and Absurd were measured with a shorter polling interval than their default:**
  0.1 s, against 1 s, 1 s and 0.25 s. With the defaults a quiet webhook would wait longer; that
  was not measured.
- **DBOS with one worker cannot keep up with 200 a second**, as the drains showed: at this polling
  interval it takes at most 80 a second.
- **Hatchet is quick at 50 a second** (10 to 11 ms) and falls behind at 200 with one worker,
  though it drained 230 a second with one when nothing else was arriving. With four workers its
  p99 moved between 105 and 1,098 ms from run to run. Why was not looked into.

Run on 2026-12-29 (UTC) with `python -m harness.latency --system <system> --out <folder>` for
each system and `python -m harness.latency --calibrate --out <folder>`, one after another under
`caffeinate`, on the machine above (Python 3.13.5, arm64), with the harness and hookgate at
`63801a0` and no local changes. Settings as in the drains. It took two sessions, because the
laptop slept in the middle of the first one: hookgate, Procrastinate and DBOS in the first, on
mains power; Absurd, Hatchet and hookgate again in the second, on battery. hookgate's medians in
the two sessions are within 5 ms of each other, and the table reads them together. The harness
refuses a run during which the laptop slept. Two things were thrown away: a whole session the day
before, for the same reason, and a first Hatchet measurement, started while the laptop was still
busy waking up; it had the same shape. Lowest and highest of every point, and every arrival, are in
[docs/results/2026-12-29-cycle-3-latency](docs/results/2026-12-29-cycle-3-latency).

Limits: one machine and no network between the parts, 30 s a run, and an empty database at the
start of each.

Run it yourself:

```bash
.venv/bin/python -m harness.latency --calibrate
for system in hookgate procrastinate dbos absurd hatchet; do
  .venv/bin/python -m harness.latency --system "$system"
done
```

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
`HOOKGATE_TEST_POSTGRES_CONTAINER="$(docker compose ps -q postgres)"`. The tests of each other
system run once its environment exists, for example
`.venv/bin/python -m harness --system procrastinate --prepare`; Hatchet's also need Docker.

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
      found are reported upstream. Done: the faults, throughput and latency. To do: the
      upstream reports
- [ ] **4.** Per-key ordering (FIFO per destination and ordering key), with its throughput
      cost, checked under the same faults
- [ ] **5.** Dead-letter replay and an admin API. Once destinations can be registered over an
      API, their URLs are checked against private, loopback and link-local addresses, at
      registration and again when the name is resolved for each delivery (SSRF)
- [ ] **6.** Demo: one command that runs a sender, hookgate and a flaky receiver, a container
      image, and a first tagged release
- [ ] **7.** Secrets encrypted at rest, with a key from the environment that can be rotated
- [ ] **8.** Retention: finished deliveries and events removed after a configurable time, with
      the cost of removing them measured under load

## Use it in your company

I set this up for companies as an independent consultant. Contact details are on my
[GitHub profile](https://github.com/pedroarrudaa).

## License

MIT
