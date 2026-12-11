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
- Fault-injection harness, `python -m harness` (cycle 2, first part):
  - sends signed webhooks to ingest and keeps which ones were acknowledged;
  - a counting receiver records every request before answering, and can hold requests so the
    fault lands while work is in flight;
  - faults on real processes: `kill-worker` (SIGKILL mid-delivery, then a replacement) and
    `pause-worker` (SIGSTOP past the lease, a second worker, then SIGCONT);
  - measures acknowledged events lost, duplicate requests, recovery time and time until the
    last request; writes the raw timeline of every run, the machine and the versions;
  - ADR-0003 (the harness measures from outside, with real faults).

### Changed

- Roadmap: the fault-injection harness and the comparative benchmark move to cycles 2 and 3,
  ahead of per-key ordering and dead-letter replay.
