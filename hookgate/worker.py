"""The delivery worker: claim due deliveries, send them signed, record each result.

One loop thread owns the database connection. It claims deliveries, hands each HTTP request
to a thread pool, and records the results as they come back, so a connection is never used by
two threads and every database step happens in the order the queue's tests check (ADR-0002).

What each response means:

* **2xx**: delivered.
* **410 Gone**: the receiver says the endpoint is gone for good. Dead-lettered at once.
* **Any other status, a timeout or a network error**: retried after the backoff delay, until
  the destination's ``max_attempts`` are used up; then dead-lettered. Re-sending costs the
  receiver one request; giving up early loses an event that was already acknowledged.
* **3xx** counts as "any other status": redirects are not followed (ADR-0002).

Every attempt is signed again with the current time. Receivers reject timestamps outside a
few minutes, so a retry hours later must not reuse the first attempt's timestamp. The
``webhook-id`` is hookgate's own event id, the same on every attempt, so the receiver can
drop the duplicates that at-least-once delivery allows.
"""

from __future__ import annotations

import logging
import random
import threading
import time
from collections.abc import Callable
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass, field
from typing import Literal

import httpx
import psycopg

from hookgate import __version__, signing, store
from hookgate.backoff import Backoff
from hookgate.db import Conn

log = logging.getLogger(__name__)

LEASE_MARGIN_SECONDS = 5.0
REAP_EVERY_SECONDS = 10.0
_MAX_RESPONSE_BYTES = 64 * 1024  # read this much of a response body, then stop
_GONE = 410

Kind = Literal["delivered", "retry", "give_up"]


@dataclass(frozen=True)
class WorkerConfig:
    concurrency: int = 8
    lease_seconds: float = 60.0
    connect_timeout: float = 5.0
    read_timeout: float = 20.0
    poll_interval: float = 1.0
    backoff: Backoff = field(default_factory=Backoff)

    def __post_init__(self) -> None:
        if self.concurrency < 1:
            raise ValueError("concurrency must be >= 1")
        if min(self.connect_timeout, self.read_timeout, self.poll_interval) <= 0:
            raise ValueError("timeouts and poll_interval must be > 0")
        needed = self.request_seconds + LEASE_MARGIN_SECONDS
        if self.lease_seconds < needed:
            raise ValueError(
                f"lease_seconds must be at least {needed:g}: the connect and read timeouts plus"
                f" {LEASE_MARGIN_SECONDS:g}s, or a slow but successful request could outlive its"
                " lease and be sent twice"
            )

    @property
    def request_seconds(self) -> float:
        return self.connect_timeout + self.read_timeout


@dataclass(frozen=True)
class Outcome:
    kind: Kind
    status_code: int | None = None
    error: str | None = None


def classify(status_code: int) -> Kind:
    if 200 <= status_code < 300:
        return "delivered"
    if status_code == _GONE:
        return "give_up"
    return "retry"


def send(client: httpx.Client, c: store.Claim, *, now: int, max_seconds: float) -> Outcome:
    """Make one delivery attempt. Never raises for anything the receiver or network does."""
    try:
        key = signing.decode_secret(c.signing_secret)
    except ValueError as exc:
        return Outcome("give_up", error=f"invalid signing secret: {exc}")
    headers = signing.signature_headers(key, f"evt_{c.event_id}", now, c.payload)
    headers["content-type"] = c.content_type
    headers["user-agent"] = f"hookgate/{__version__}"

    deadline = time.monotonic() + max_seconds
    try:
        with client.stream("POST", c.url, content=c.payload, headers=headers) as response:
            # Only the status matters. Read a bounded part of the body so a well-behaved
            # receiver's connection can be reused, and stop at the deadline so one that trickles
            # bytes cannot hold the attempt open past its lease.
            received = 0
            for chunk in response.iter_raw():
                received += len(chunk)
                if received > _MAX_RESPONSE_BYTES or time.monotonic() > deadline:
                    break
            status = response.status_code
    except httpx.TimeoutException as exc:
        return Outcome("retry", error=f"timeout: {type(exc).__name__}")
    except httpx.HTTPError as exc:
        return Outcome("retry", error=f"{type(exc).__name__}: {exc}"[:500])

    kind = classify(status)
    return Outcome(kind, status, None if kind == "delivered" else f"HTTP {status}")


class Worker:
    def __init__(
        self,
        connect: Callable[[], Conn],
        config: WorkerConfig | None = None,
        *,
        rng: random.Random | None = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._connect = connect
        self.config = config or WorkerConfig()
        # Jitter only needs to spread retries out, not to be unpredictable to an attacker.
        self._rng = rng or random.Random()  # noqa: S311
        self._clock = clock

    def run(self, stop: threading.Event, *, until_idle: bool = False) -> None:
        """Deliver until ``stop`` is set, then finish the requests in flight and return.

        With ``until_idle`` it also returns once nothing is in flight and nothing is due.
        """
        cfg = self.config
        timeout = httpx.Timeout(cfg.read_timeout, connect=cfg.connect_timeout)
        limits = httpx.Limits(
            max_connections=cfg.concurrency, max_keepalive_connections=cfg.concurrency
        )
        with (
            httpx.Client(timeout=timeout, limits=limits, follow_redirects=False) as client,
            ThreadPoolExecutor(cfg.concurrency, thread_name_prefix="hookgate-send") as pool,
        ):
            self._loop(stop, until_idle, client, pool)

    def _loop(
        self,
        stop: threading.Event,
        until_idle: bool,
        client: httpx.Client,
        pool: ThreadPoolExecutor,
    ) -> None:
        cfg = self.config
        conn: Conn | None = None
        in_flight: dict[Future[Outcome], store.Claim] = {}
        next_reap = 0.0
        while True:
            try:
                if conn is None or conn.closed or conn.broken:
                    conn = self._connect()
                # Results before new claims: after an outage longer than the lease, the
                # deliveries whose results this worker holds are due again, and claiming first
                # would send them a second time.
                for future in [f for f in in_flight if f.done()]:
                    self._record_finished(conn, in_flight, future)
                if not stop.is_set():
                    if time.monotonic() >= next_reap:
                        if reaped := store.reap_exhausted(conn):
                            log.warning(
                                "dead-lettered %d deliveries lost on their last try", reaped
                            )
                        next_reap = time.monotonic() + REAP_EVERY_SECONDS
                    if free := cfg.concurrency - len(in_flight):
                        for c in store.claim(conn, batch=free, lease_seconds=cfg.lease_seconds):
                            future = pool.submit(
                                send,
                                client,
                                c,
                                now=int(self._clock()),
                                max_seconds=cfg.request_seconds,
                            )
                            in_flight[future] = c
                if not in_flight:
                    if stop.is_set() or until_idle:
                        return
                    stop.wait(cfg.poll_interval)
                    continue
                wait(in_flight, timeout=cfg.poll_interval, return_when=FIRST_COMPLETED)
            except psycopg.Error:
                # Results not yet recorded stay in memory and are recorded after reconnecting.
                # Results still in flight when a stopping worker gives up on an unreachable
                # database are sent again once their leases expire: at-least-once, never lost.
                log.exception("database error; reconnecting")
                if conn is not None:
                    conn.close()
                conn = None
                if stop.wait(cfg.poll_interval):
                    return

    def _record_finished(
        self, conn: Conn, in_flight: dict[Future[Outcome], store.Claim], future: Future[Outcome]
    ) -> None:
        """Record a finished request, then forget it. If the connection fails, the result is
        kept and recorded again after reconnecting; that is safe because the store recognises
        a result already accepted under the same lease token. Any other database error drops
        the result, so one bad result cannot wedge the worker; its delivery is sent again once
        its lease expires."""
        try:
            self._record(conn, in_flight[future], future.result())
        except psycopg.OperationalError:
            raise
        except psycopg.Error:
            del in_flight[future]
            raise
        del in_flight[future]

    def _record(self, conn: Conn, c: store.Claim, outcome: Outcome) -> None:
        where = f"delivery {c.delivery_id} (event {c.event_id}, attempt {c.attempt})"
        if outcome.kind == "delivered":
            assert outcome.status_code is not None
            if store.complete(conn, c, status_code=outcome.status_code):
                log.info("%s delivered: HTTP %d", where, outcome.status_code)
            else:
                log.warning("%s delivered, but the lease was lost; result fenced out", where)
            return
        error = outcome.error or "unknown error"
        retry_in = None
        if outcome.kind == "retry":
            retry_in = self.config.backoff.delay(c.attempt, self._rng)
        result = store.fail(
            conn, c, error=error, retry_in=retry_in, status_code=outcome.status_code
        )
        if result == "retry_scheduled":
            log.info("%s failed (%s); retry in %.0fs", where, error, retry_in or 0)
        elif result == "dead":
            log.warning("%s failed (%s); dead-lettered", where, error)
        elif result == "already_recorded":
            log.info("%s failed (%s); already recorded before the connection broke", where, error)
        else:
            log.warning("%s failed (%s), but the lease was lost; result fenced out", where, error)
