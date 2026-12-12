"""The delivery queue, kept in PostgreSQL.

Life of a delivery::

    ingest ──> pending ──claim──> leased ──complete──> delivered
                  ^                  │
                  └──fail (retry)────┤
                                     └──fail (give up / out of attempts)──> dead

Guarantees, and how each one is enforced:

* **No duplicate events.** ``(source_id, external_id)`` is unique; a repeated webhook-id
  returns the stored event.
* **An event is never lost after the sender got its 2xx.** The event and its deliveries are
  written in one transaction before ``ingest`` returns (a transactional outbox).
* **At-least-once delivery.** A worker that crashes keeps its lease only until it expires;
  then the row is claimable again.
* **One owner at a time.** ``claim`` locks candidate rows with ``FOR UPDATE SKIP LOCKED``, so
  concurrent workers take disjoint rows instead of waiting on each other.
* **A worker that lost its lease cannot overwrite the result.** Each claim issues a new
  ``lease_token``; ``complete`` and ``fail`` only update the row if the token still matches
  (a fencing token). The decision rests on the token, not on clocks.
* **Recording a result twice is harmless.** A worker whose connection broke right after the
  COMMIT cannot know the result was stored, so it records it again. ``complete`` and ``fail``
  recognise a result already accepted under the same lease token and change nothing.

All times come from the database clock (``now()``), so workers with skewed clocks still agree
on when a lease expires.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal
from uuid import UUID

from hookgate.db import Conn

FailOutcome = Literal["retry_scheduled", "dead", "fenced", "already_recorded"]


@dataclass(frozen=True)
class Ingested:
    event_id: int
    duplicate: bool
    deliveries_created: int


@dataclass(frozen=True)
class Claim:
    delivery_id: int
    lease_token: UUID
    attempt: int
    max_attempts: int
    event_id: int
    external_id: str
    payload: bytes
    content_type: str
    url: str
    signing_secret: str


def create_source(conn: Conn, source_id: str, secrets: list[str]) -> None:
    conn.execute("INSERT INTO sources (id, secrets) VALUES (%s, %s)", (source_id, secrets))


def source_secrets(conn: Conn, source_id: str) -> list[str] | None:
    """The secrets that verify ``source_id``'s webhooks, or None if there is no such source."""
    row = conn.execute("SELECT secrets FROM sources WHERE id = %s", (source_id,)).fetchone()
    return None if row is None else list(row["secrets"])


def add_destination(
    conn: Conn, source_id: str, url: str, signing_secret: str, *, max_attempts: int = 12
) -> int:
    row = conn.execute(
        "INSERT INTO destinations (source_id, url, signing_secret, max_attempts)"
        " VALUES (%s, %s, %s, %s) RETURNING id",
        (source_id, url, signing_secret, max_attempts),
    ).fetchone()
    assert row is not None
    return int(row["id"])


def ingest(
    conn: Conn,
    *,
    source_id: str,
    external_id: str,
    payload: bytes,
    content_type: str = "application/json",
    ordering_key: str | None = None,
) -> Ingested:
    """Store an event once and fan it out to every active destination of its source."""
    with conn.transaction():
        row = conn.execute(
            "INSERT INTO events (source_id, external_id, ordering_key, payload, content_type)"
            " VALUES (%s, %s, %s, %s, %s)"
            " ON CONFLICT (source_id, external_id) DO NOTHING RETURNING id",
            (source_id, external_id, ordering_key, payload, content_type),
        ).fetchone()
        if row is None:
            # A concurrent insert of the same key waits on the unique index until the first
            # transaction ends, so by now the winning row is committed and visible.
            existing = conn.execute(
                "SELECT id FROM events WHERE source_id = %s AND external_id = %s",
                (source_id, external_id),
            ).fetchone()
            assert existing is not None
            return Ingested(int(existing["id"]), duplicate=True, deliveries_created=0)

        event_id = int(row["id"])
        created = conn.execute(
            "INSERT INTO deliveries (event_id, destination_id)"
            " SELECT %s, id FROM destinations WHERE source_id = %s AND active",
            (event_id, source_id),
        ).rowcount
        return Ingested(event_id, duplicate=False, deliveries_created=created)


_CLAIM_SQL = """
WITH due AS (
    SELECT d.id
    FROM deliveries d
    JOIN destinations t ON t.id = d.destination_id
    WHERE d.state = 'pending'
      AND d.next_attempt_at <= now()
      AND (d.lease_expires_at IS NULL OR d.lease_expires_at <= now())
      AND d.attempts < t.max_attempts
    ORDER BY d.next_attempt_at, d.id
    LIMIT %(batch)s
    FOR UPDATE OF d SKIP LOCKED
)
UPDATE deliveries d
SET attempts = d.attempts + 1,
    lease_token = gen_random_uuid(),
    lease_expires_at = now() + make_interval(secs => %(lease)s)
FROM due, events e, destinations t
WHERE d.id = due.id AND e.id = d.event_id AND t.id = d.destination_id
RETURNING d.id AS delivery_id, d.lease_token, d.attempts AS attempt, t.max_attempts,
          e.id AS event_id, e.external_id, e.payload, e.content_type,
          t.url, t.signing_secret
"""


def claim(conn: Conn, *, batch: int = 10, lease_seconds: float = 30.0) -> list[Claim]:
    """Lease up to ``batch`` due deliveries. The attempt counter grows at claim time, so an
    attempt that crashes the worker still counts against ``max_attempts``."""
    if batch < 1 or lease_seconds <= 0:
        raise ValueError("batch must be >= 1 and lease_seconds > 0")
    with conn.transaction():
        rows = conn.execute(_CLAIM_SQL, {"batch": batch, "lease": lease_seconds}).fetchall()
    claims = [
        Claim(
            delivery_id=int(r["delivery_id"]),
            lease_token=r["lease_token"],
            attempt=int(r["attempt"]),
            max_attempts=int(r["max_attempts"]),
            event_id=int(r["event_id"]),
            external_id=r["external_id"],
            payload=bytes(r["payload"]),
            content_type=r["content_type"],
            url=r["url"],
            signing_secret=r["signing_secret"],
        )
        for r in rows
    ]
    return sorted(claims, key=lambda c: c.delivery_id)


def _log_attempt(
    conn: Conn, c: Claim, *, status_code: int | None, error: str | None, accepted: bool
) -> None:
    conn.execute(
        "INSERT INTO delivery_attempts"
        " (delivery_id, attempt_no, lease_token, status_code, error, accepted)"
        " VALUES (%s, %s, %s, %s, %s, %s)",
        (c.delivery_id, c.attempt, c.lease_token, status_code, error, accepted),
    )


def _already_recorded(conn: Conn, c: Claim) -> bool:
    """True if a result of this claim was accepted before. Tokens are unique per claim."""
    row = conn.execute(
        "SELECT EXISTS (SELECT 1 FROM delivery_attempts"
        " WHERE delivery_id = %s AND lease_token = %s AND accepted) AS recorded",
        (c.delivery_id, c.lease_token),
    ).fetchone()
    return bool(row and row["recorded"])


def complete(conn: Conn, c: Claim, *, status_code: int) -> bool:
    """Mark the delivery done. Returns False if this worker no longer owns it.

    An expired lease alone does not reject the result: if nobody has claimed the row since,
    the token still matches, and accepting avoids sending the event a second time. Calling it
    again for a result already accepted returns True and changes nothing.
    """
    with conn.transaction():
        row = conn.execute(
            "UPDATE deliveries"
            " SET state = 'delivered', finished_at = now(), last_error = NULL,"
            "     lease_token = NULL, lease_expires_at = NULL"
            " WHERE id = %s AND lease_token = %s AND state = 'pending'"
            " RETURNING id",
            (c.delivery_id, c.lease_token),
        ).fetchone()
        accepted = row is not None
        if not accepted and _already_recorded(conn, c):
            return True
        _log_attempt(conn, c, status_code=status_code, error=None, accepted=accepted)
    return accepted


_FAIL_SQL = """
UPDATE deliveries d
SET state = CASE WHEN x.dead THEN 'dead' ELSE 'pending' END::delivery_state,
    next_attempt_at = CASE WHEN x.dead THEN d.next_attempt_at
                           ELSE now() + make_interval(secs => %(delay)s) END,
    finished_at = CASE WHEN x.dead THEN now() END,
    last_error = %(error)s,
    lease_token = NULL,
    lease_expires_at = NULL
FROM (
    SELECT d2.id, (%(give_up)s OR d2.attempts >= t.max_attempts) AS dead
    FROM deliveries d2 JOIN destinations t ON t.id = d2.destination_id
    WHERE d2.id = %(id)s
) x
WHERE d.id = x.id AND d.lease_token = %(token)s AND d.state = 'pending'
RETURNING d.state::text AS state
"""


def fail(
    conn: Conn,
    c: Claim,
    *,
    error: str,
    retry_in: float | None,
    status_code: int | None = None,
) -> FailOutcome:
    """Record a failed attempt. ``retry_in=None`` gives up now (a non-retryable response);
    otherwise the delivery is retried after ``retry_in`` seconds unless it is out of attempts.
    Calling it again for a result already accepted returns ``"already_recorded"`` and changes
    nothing.
    """
    if retry_in is not None and retry_in < 0:
        raise ValueError("retry_in must be >= 0")
    with conn.transaction():
        row = conn.execute(
            _FAIL_SQL,
            {
                "id": c.delivery_id,
                "token": c.lease_token,
                "give_up": retry_in is None,
                "delay": retry_in or 0.0,
                "error": error[:2000],
            },
        ).fetchone()
        accepted = row is not None
        if not accepted and _already_recorded(conn, c):
            return "already_recorded"
        _log_attempt(conn, c, status_code=status_code, error=error[:2000], accepted=accepted)
    if row is None:
        return "fenced"
    return "dead" if row["state"] == "dead" else "retry_scheduled"


def reap_exhausted(conn: Conn) -> int:
    """Dead-letter deliveries whose last allowed attempt never reported back.

    ``claim`` skips rows that are out of attempts, so without this a worker crash during the
    final attempt would leave the row pending forever.
    """
    with conn.transaction():
        return conn.execute(
            "UPDATE deliveries d"
            " SET state = 'dead', finished_at = now(),"
            "     last_error = 'worker lost during the final attempt',"
            "     lease_token = NULL, lease_expires_at = NULL"
            " FROM destinations t"
            " WHERE t.id = d.destination_id AND d.state = 'pending'"
            "   AND d.attempts >= t.max_attempts AND d.lease_expires_at <= now()"
        ).rowcount
