# ADR-0002: Synchronous ingest and worker, on waitress and httpx

- **Status:** accepted
- **Date:** 2026-12-11

## Context

Cycle 1 adds the two processes that turn the queue into a gateway: an HTTP endpoint that
accepts webhooks, and a worker that delivers them. Three choices come with it: the concurrency
model, the server for inbound requests and the client for outbound ones.

What shapes the choice:

1. **The queue code is synchronous** (`psycopg` in autocommit mode, one `conn.transaction()` per
   unit of work) and already tested against a real PostgreSQL, including the races.
2. **Cycle 2 kills these processes mid-flight** and has to explain where each fault can land.
   The fewer paths a delivery can take, the easier that is to argue about and to test.
3. **The target load is thousands of events per minute** (ADR-0001), not hundreds of thousands
   of requests in flight.
4. **Standard library first.** A new runtime dependency needs a reason.

## Decision

**Synchronous code with threads.**

- *Ingest* is a plain WSGI function, with no framework: it has one route. Each server thread
  keeps its own database connection.
- *The worker* keeps up to `concurrency` deliveries in flight. One loop thread claims
  deliveries and records results on its own connection; a thread pool only makes the HTTP
  requests. A connection is therefore never shared by two threads, and every database step of
  a delivery happens in the same order as in the queue's tests.

**waitress serves ingest.** It is a production WSGI server written in pure Python, with no
dependencies outside the standard library, and it runs on Linux, macOS and Windows.

**httpx sends deliveries.** It has separate timeouts for connecting, writing, reading and
waiting for a pooled connection; it reuses connections to the same receiver; and it does not
follow redirects unless asked to.

**A lease must outlast a request.** The worker refuses to start unless `lease_seconds` is
larger than the connect and read timeouts together, plus a margin. Otherwise a slow but
successful request could finish after its lease expired, another worker would send the event
again, and the receiver would get a duplicate it did not need to get. (The fencing token from
ADR-0001 keeps the *record* correct either way; this rule keeps duplicates rare.)

## Alternatives considered

- **asyncio** (an ASGI server, `httpx.AsyncClient`, psycopg's async API). One process could wait
  on many more slow receivers at once. It would mean rewriting the tested queue code, and task
  cancellation adds places where a fault can land. Not needed at the target load; revisit if
  cycle 3 shows the worker, not PostgreSQL, is the bottleneck.
- **`http.server` from the standard library** for ingest. Its documentation says it is not
  recommended for production and only implements basic security checks.
- **`urllib.request`** for deliveries. One timeout for every phase, no connection reuse, and it
  follows redirects by default: a receiver answering 3xx would make the worker send the signed
  payload to a URL the destination's owner never registered.
- **Flask or FastAPI.** A framework for a single route; FastAPI is also asynchronous.

## Consequences

- Two runtime dependencies besides psycopg: `httpx` and `waitress` (plus `types-waitress` for
  the type checker, in development only).
- One worker process handles as many slow receivers at once as it has threads. More throughput
  comes from more worker processes, which `FOR UPDATE SKIP LOCKED` already allows. Cycle 3
  measures where this stops scaling.
- A redirect is a failed attempt, not a hop. A destination that moves must be updated.
