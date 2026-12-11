# ADR-0001: PostgreSQL is the queue

- **Status:** accepted
- **Date:** 2026-12-09

## Context

hookgate must accept a webhook, acknowledge it, and deliver it later, possibly many times, to
several destinations. Two facts drive the design:

1. **The acknowledgement is a promise.** Once the sender gets a 2xx it stops retrying. If the
   event is lost after that, nobody will ever resend it.
2. **The target users are small teams** (and the automation agencies that build for them). They
   already run PostgreSQL. Each extra piece of infrastructure is something they must operate.

Options considered: a broker (RabbitMQ, SQS), a log (Kafka, Redis Streams), or PostgreSQL alone.

## Decision

Keep events and deliveries in PostgreSQL and use it as the queue.

- **Transactional outbox.** `ingest` writes the event and one delivery row per destination in
  the same transaction, and returns only after it commits. With a separate broker the gateway
  would have to write to the database *and* publish to the broker, and a crash between the two
  either loses the event or publishes one that was never stored (the dual-write problem).
- **Claiming with `FOR UPDATE SKIP LOCKED`.** A worker selects due rows and locks them; rows
  already locked by another worker are skipped instead of waited on. Workers scale out
  without coordinating with each other.
- **Leases instead of long transactions.** The claim commits right away and stores a lease
  (`lease_token`, `lease_expires_at`). The HTTP call happens outside any transaction, so a
  slow receiver does not hold row locks or keep a transaction open (which would block
  vacuum). If the worker dies, the lease expires and another worker takes the row.
- **Fencing tokens.** A lease can expire while its worker is still alive, for example during a
  long garbage-collection pause or a network stall. Then two workers believe they own the row.
  Every claim writes a new random `lease_token`, and `complete` and `fail` update the row only
  if the token still matches. The stale worker's write matches nothing and is logged with
  `accepted = false`. The database clock (`now()`) sets every deadline, so skew between worker
  machines does not matter.
- **Attempts are counted at claim time,** not at failure time, so a payload that crashes the
  worker every time still runs out of attempts. `reap_exhausted` dead-letters a row whose final
  attempt never reported back.

## Consequences

- **At-least-once, not exactly-once.** If a receiver processes a request and the worker dies
  before recording it, the delivery is sent again. Exactly-once delivery over HTTP is not
  possible without the receiver's help, so every request carries a stable `webhook-id` the
  receiver can deduplicate on.
- **Throughput ceiling.** One PostgreSQL primary limits throughput to what it can commit. For
  the target users (thousands, not millions, of events per minute) this is enough; cycle 5
  measures the real ceiling instead of assuming it.
- **Table growth.** Finished rows stay in `deliveries`. The partial index `deliveries_due`
  covers only pending rows, so the claim query stays fast as history grows. Retention and
  partitioning are left for later.
- **No new infrastructure.** Backups, monitoring and access control are whatever the team
  already does for PostgreSQL.

## References

- PostgreSQL documentation, `SELECT ... FOR UPDATE SKIP LOCKED` (locking clause).
- Martin Kleppmann, "How to do distributed locking" (2016): why leases need fencing tokens.
- Chris Richardson, "Pattern: Transactional outbox", microservices.io.
- Standard Webhooks specification, standardwebhooks.com.
