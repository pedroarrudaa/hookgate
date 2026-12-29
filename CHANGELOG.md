# Changelog

Notable changes to this project. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[semantic versioning](https://semver.org/).

## [Unreleased]

### Added

- Standard Webhooks signatures (HMAC-SHA256): signing and verification with a constant-time
  comparison, a ±5 minute replay window, and up to four secrets per source during a key
  rotation.
- Retry schedule: capped exponential backoff with full jitter.
- PostgreSQL delivery queue:
  - ingest stores each event once per source and webhook id, and writes one delivery per active
    destination in the same transaction (transactional outbox);
  - workers claim due deliveries with `FOR UPDATE SKIP LOCKED` and hold them under a lease;
  - every claim issues a fencing token, and a result is accepted only with the current token;
  - a failed attempt is retried after a delay or dead-lettered, and a delivery whose final
    attempt never reported back is dead-lettered by `reap_exhausted`;
  - migrations run under an advisory lock, so concurrent starts apply each one once.
- CI: lint, format check, strict type check and the test suite against PostgreSQL 17.
- ADR-0001 (PostgreSQL is the queue) and the theory notes index.
- Ingest endpoint, `POST /webhooks/<source_id>`, a plain WSGI app:
  - verifies the signature, stores the event once and answers 202, or 200 for a repeated
    `webhook-id`;
  - answers 2xx only after the commit, and 503 when storage fails, so the sender retries;
  - refuses a body over the size limit (1 MiB by default) before reading it.
- Delivery worker:
  - keeps up to `concurrency` requests in flight; one loop thread owns the database connection
    and records the results;
  - 2xx is delivered, 410 is dead-lettered at once, any other status, timeout or network error is
    retried with backoff until `max_attempts`;
  - redirects are not followed;
  - every attempt is signed again with the current time, under a stable `evt_<id>` webhook-id;
  - refuses a lease shorter than the connect and read timeouts plus 5 seconds;
  - on SIGTERM or SIGINT, finishes the requests in flight and exits.
- `hookgate` command: `migrate`, `add-source`, `add-destination`, `serve` (under waitress) and
  `worker`. Secrets are generated when not given and checked before they are stored.
- ADR-0002 (synchronous ingest and worker, on waitress and httpx). New runtime dependencies:
  httpx and waitress.
- Fault-injection harness, `python -m harness` (cycle 2):
  - sends signed webhooks to ingest and retries like a real sender (5xx, 429 or no answer, same
    webhook id, up to 30 s); keeps which ones were acknowledged;
  - a counting receiver records every request before answering, and can hold requests so the
    fault lands while work is in flight; a request cut off mid-body is counted apart;
  - five faults on real processes, a real PostgreSQL and real sockets: `kill-worker` (SIGKILL
    mid-delivery, then a replacement), `pause-worker` (SIGSTOP past the lease, a second worker,
    then SIGCONT), `restart-postgres` (the server stopped for 10 s, then started),
    `drop-after-commit` (a proxy reading the PostgreSQL wire protocol closes each connection
    right after its next COMMIT) and `partition` (a proxy drops everything between the workers
    and the receiver for 10 s);
  - measures acknowledged events lost, duplicate requests, sender retries, recovery time and
    time until the last request; writes the raw timeline of every run, the machine, the
    versions and the settings of the system under test;
  - first results in `docs/results/` and the README;
  - ADR-0003 (the harness measures from outside, with real faults).
- Harness, cycle 3 (first part): other systems under the same faults.
  - `--system procrastinate` measures Procrastinate 3.12.0 in its own virtual environment
    (`harness/apps/procrastinate`, built with `--prepare` or on first use); its ingest app
    keeps hookgate's contract (signature checked, webhook id stored once, 2xx only after the
    commit), and a periodic task retries jobs whose worker has been silent for 8 s, the same
    budget as hookgate's lease;
  - workers run under a supervisor that restarts any worker that exits on its own, as systemd
    or Kubernetes would, and counts the restarts;
  - the sender keeps a fixed rate, 50 webhooks a second by default, so a fault lands at the
    same point of the workload whichever system is measured; `--rate 0` restores the old
    sender;
  - a new measure, the longest wait: from an event's acknowledgement to its first arrival;
  - the report names the system under test, records this repository's commit for every
    system, shows each system's own counts, and leaves the output folder (a local path) out of
    the recorded command;
  - first results next to hookgate in `docs/results/` and the README;
  - ADR-0004 (other systems run in their own environments, under the same contract).
- Harness, cycle 3 (second part): three more systems, and every system measured again on one
  commit.
  - `--system dbos` measures DBOS 3.7.0 (`harness/apps/dbos`): a queued workflow per webhook,
    the webhook id as the workflow id, and a worker that keeps its executor id when it is
    restarted, so it recovers its own workflows;
  - `--system absurd` measures Absurd 0.5.1 (`harness/apps/absurd`): its schema is downloaded
    from the release and checked against a SHA-256, the webhook id is the idempotency key, and
    claims expire after 8 s;
  - `--system hatchet` measures Hatchet engine v0.124.3 with hatchet-sdk 2.0.3
    (`harness/apps/hatchet`): the engine runs in Docker from the `hatchet-lite` image, with
    PostgreSQL as its message queue; the workflow is registered before ingest takes traffic,
    the idempotency key is made from the webhook id, and an attempt times out after 8 s;
  - each system reports its own counts: workflows dispatched again (DBOS), runs and claims
    expired (Absurd), attempts retried, timed out and reassigned (Hatchet);
  - each run sends one warm-up webhook through the whole system and starts the workload once it
    has arrived, so a worker's start-up time no longer counts as the first events' wait; how
    long it took is kept as `warmup_seconds`;
  - results for all five systems in `docs/results/` and the README.
- Harness, cycle 3 (third part): throughput by worker count.
  - `python -m harness.throughput --system <system>` fills the system's queue through ingest
    with no worker running, then starts 1, 2, 4 and 8 workers and reads deliveries a second
    between the 10th and 90th percentile of first arrivals; 5 drains per worker count, each on
    a fresh database, with every arrival in the raw data;
  - `--calibrate` measures the harness alone: client processes post straight to the receiver,
    which keeps connections open in this mode;
  - a point during which the machine slept is refused: the monotonic clock stops while it
    sleeps, and the numbers still look plausible;
  - results for all five systems and the harness alone in `docs/results/` and the README;
  - ADR-0005 (throughput read from a drained backlog).
- Harness, cycle 3 (fourth part): latency at a fixed rate.
  - `python -m harness.latency --system <system>` sends 50 and 200 webhooks a second for 30 s, at
    moments drawn beforehand from a seed, and reads p50 and p99 from the moment each was due to
    its first arrival; 3 runs per point, with 1 and 4 workers;
  - `--calibrate` measures the harness alone, and a run that fell behind is marked;
  - results for all five systems and the harness alone in `docs/results/` and the README;
  - ADR-0006 (latency counted from when a webhook was due).

### Changed

- Roadmap: SSRF checks join cycle 5 (admin API), a container image and a first release
  join cycle 6 (demo), and two cycles are added: secrets encrypted at rest (7) and retention
  (8). The limits list names them.
- README introduction and package description: they no longer promise per-key ordering
  or dead-letter replay, which are cycles 4 and 5.
- Harness: the apps for Procrastinate, DBOS, Absurd and Hatchet reuse one HTTP client per
  worker, as hookgate's worker does. Each made a new client for every delivery, about 10 ms of
  CPU each. The fault results published before were measured with the old apps.
- Development environment: measured on Python 3.13 built for arm64 instead of an x86_64 Python
  3.12 under Rosetta 2. CI still runs Python 3.12.
- Roadmap: the fault-injection harness and the comparative benchmark move to cycles 2 and 3,
  ahead of per-key ordering and dead-letter replay.

### Fixed

- Worker: after a database outage longer than the lease, it claimed its own deliveries again
  and sent them a second time before recording the results it already held. It now records
  finished requests before claiming more. Found by the harness's `restart-postgres` fault.
- Worker: when the database failed while it was recording a result, the result was dropped and
  the delivery sent again after its lease. The result is now kept and recorded after
  reconnecting, and `complete` and `fail` recognise a result already accepted under the same
  lease token, so recording it twice (after a COMMIT whose confirmation was lost) changes
  nothing. Found by the same fault.
- Harness: `drop-after-commit` cut connections only after an explicit COMMIT, so it never fired
  against a client in autocommit mode (Absurd's). It now also cuts after a statement that
  committed on its own.
- Harness: stopping a worker's process group could raise `PermissionError` on macOS when the
  group had already exited; it is now treated like a group that is gone.
