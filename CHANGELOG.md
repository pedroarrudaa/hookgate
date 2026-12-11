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

### Changed

- Roadmap: the fault-injection harness and the comparative benchmark move to cycles 2 and 3,
  ahead of per-key ordering and dead-letter replay.
