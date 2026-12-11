# hookgate

[![CI](https://github.com/pedroarrudaa/hookgate/actions/workflows/ci.yml/badge.svg)](https://github.com/pedroarrudaa/hookgate/actions/workflows/ci.yml)

Webhooks get lost, duplicated and reordered. The sender retries when your server is slow, your
server is down when the sender gives up, and two copies of `invoice.paid` arrive in the wrong
order. hookgate sits in front of your receivers and makes that their problem no longer.

It verifies each inbound webhook, stores it exactly once, and delivers it to every subscribed
destination with signed requests, retries with jittered backoff, and a dead-letter state you
can replay from. The only infrastructure it needs is PostgreSQL.

> **Status: cycle 1.** Ingest, the delivery worker and the `hookgate` command work end to end
> against PostgreSQL. The fault-injection harness is next; see the [roadmap](#roadmap).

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
- Source and destination secrets are stored in plain text in the database.
- hookgate does not terminate TLS; put it behind a reverse proxy.
- No per-key ordering (cycle 4) and no dead-letter replay (cycle 5) yet.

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

## Roadmap

Each cycle is one feature with its tests.

- [x] **0.** Signatures, retry schedule, PostgreSQL queue (ingest, claim, complete, fail, reap)
- [x] **1.** HTTP ingest endpoint and a delivery worker (timeouts, which status codes retry)
- [ ] **2.** Fault-injection harness: one workload (each job makes one HTTP call to a receiver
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
