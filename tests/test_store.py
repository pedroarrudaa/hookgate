import threading
from collections.abc import Callable

import pytest

from hookgate import db, store
from tests.conftest import force_lease_expiry, make_due

pytestmark = pytest.mark.db

SECRET = "whsec_" + "a" * 32


def setup_source(conn: db.Conn, destinations: int = 1, max_attempts: int = 12) -> list[int]:
    store.create_source(conn, "billing", [SECRET])
    return [
        store.add_destination(
            conn, "billing", f"https://example.test/hook/{i}", SECRET, max_attempts=max_attempts
        )
        for i in range(destinations)
    ]


def ingest(conn: db.Conn, external_id: str) -> store.Ingested:
    return store.ingest(conn, source_id="billing", external_id=external_id, payload=b"{}")


def states(conn: db.Conn) -> dict[str, int]:
    rows = conn.execute("SELECT state::text, count(*) AS n FROM deliveries GROUP BY 1").fetchall()
    return {r["state"]: r["n"] for r in rows}


def test_migrations_are_idempotent(conn: db.Conn) -> None:
    assert db.migrate(conn) == []


def test_ingest_fans_out_to_every_active_destination(conn: db.Conn) -> None:
    setup_source(conn, destinations=3)
    result = ingest(conn, "evt_1")
    assert not result.duplicate
    assert result.deliveries_created == 3


def test_repeated_webhook_id_is_stored_once(conn: db.Conn) -> None:
    setup_source(conn, destinations=2)
    first = ingest(conn, "evt_1")
    second = ingest(conn, "evt_1")
    assert second.duplicate
    assert second.event_id == first.event_id
    assert states(conn) == {"pending": 2}


def test_concurrent_duplicates_create_one_event(
    connect: Callable[[], db.Conn], conn: db.Conn
) -> None:
    setup_source(conn, destinations=1)
    results: list[store.Ingested] = []
    barrier = threading.Barrier(8)

    def worker() -> None:
        c = connect()
        barrier.wait()
        results.append(ingest(c, "evt_race"))

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert sum(not r.duplicate for r in results) == 1
    assert len({r.event_id for r in results}) == 1
    assert states(conn) == {"pending": 1}


def test_concurrent_workers_never_claim_the_same_delivery(
    connect: Callable[[], db.Conn], conn: db.Conn
) -> None:
    setup_source(conn, destinations=1)
    for i in range(300):
        ingest(conn, f"evt_{i}")

    claimed: list[int] = []
    lock = threading.Lock()
    barrier = threading.Barrier(8)

    def worker() -> None:
        c = connect()
        barrier.wait()
        while batch := store.claim(c, batch=7, lease_seconds=60):
            with lock:
                claimed.extend(cl.delivery_id for cl in batch)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert len(claimed) == 300
    assert len(set(claimed)) == 300


def test_leased_rows_are_not_claimed_again(conn: db.Conn) -> None:
    setup_source(conn)
    ingest(conn, "evt_1")
    assert len(store.claim(conn)) == 1
    assert store.claim(conn) == []


def test_complete_marks_delivered(conn: db.Conn) -> None:
    setup_source(conn)
    ingest(conn, "evt_1")
    (c,) = store.claim(conn)
    assert c.attempt == 1
    assert store.complete(conn, c, status_code=204)
    assert states(conn) == {"delivered": 1}


def attempts(conn: db.Conn) -> list[bool]:
    return [r["accepted"] for r in conn.execute("SELECT accepted FROM delivery_attempts")]


def test_recording_a_delivered_result_twice_changes_nothing(conn: db.Conn) -> None:
    # The worker's connection broke right after the COMMIT: it cannot know the result was
    # stored, so it records it again after reconnecting.
    setup_source(conn)
    ingest(conn, "evt_1")
    (c,) = store.claim(conn)
    assert store.complete(conn, c, status_code=200)
    assert store.complete(conn, c, status_code=200)
    assert states(conn) == {"delivered": 1}
    assert attempts(conn) == [True]


def test_recording_a_failure_twice_changes_nothing(conn: db.Conn) -> None:
    setup_source(conn)
    ingest(conn, "evt_1")
    (c,) = store.claim(conn)
    assert store.fail(conn, c, error="HTTP 503", retry_in=0) == "retry_scheduled"
    (again,) = store.claim(conn)
    assert store.fail(conn, c, error="HTTP 503", retry_in=0) == "already_recorded"
    assert attempts(conn) == [True]
    # The second call did not release the new owner's lease.
    assert store.complete(conn, again, status_code=200)


def test_a_worker_that_lost_its_lease_is_fenced_out(conn: db.Conn) -> None:
    setup_source(conn)
    ingest(conn, "evt_1")
    (slow,) = store.claim(conn)
    force_lease_expiry(conn, slow.delivery_id)
    (fast,) = store.claim(conn)

    assert fast.delivery_id == slow.delivery_id
    assert fast.lease_token != slow.lease_token
    assert fast.attempt == 2

    # The stale worker reports while the new owner is still sending: the dangerous order.
    # Neither report may touch the row, or it would release the new owner's lease and let a
    # third worker send the event concurrently.
    assert store.fail(conn, slow, error="late", retry_in=0) == "fenced"
    assert not store.complete(conn, slow, status_code=200)
    assert store.fail(conn, slow, error="late", retry_in=None) == "fenced"
    row = conn.execute(
        "SELECT state::text, lease_token, attempts FROM deliveries WHERE id = %s",
        (fast.delivery_id,),
    ).fetchone()
    assert row == {"state": "pending", "lease_token": fast.lease_token, "attempts": 2}
    assert store.claim(conn) == []

    assert store.complete(conn, fast, status_code=200)
    assert states(conn) == {"delivered": 1}

    log = conn.execute("SELECT attempt_no, accepted FROM delivery_attempts ORDER BY id").fetchall()
    assert [(r["attempt_no"], r["accepted"]) for r in log] == [
        (1, False),
        (1, False),
        (1, False),
        (2, True),
    ]


def test_expired_lease_with_no_new_owner_still_accepts_the_result(conn: db.Conn) -> None:
    setup_source(conn)
    ingest(conn, "evt_1")
    (c,) = store.claim(conn)
    force_lease_expiry(conn, c.delivery_id)
    assert store.complete(conn, c, status_code=200)


def test_failure_schedules_a_retry_in_the_future(conn: db.Conn) -> None:
    setup_source(conn)
    ingest(conn, "evt_1")
    (c,) = store.claim(conn)
    assert store.fail(conn, c, error="HTTP 503", status_code=503, retry_in=30) == "retry_scheduled"
    assert store.claim(conn) == []

    make_due(conn, c.delivery_id)
    (again,) = store.claim(conn)
    assert again.attempt == 2


def test_non_retryable_failure_goes_straight_to_dead(conn: db.Conn) -> None:
    setup_source(conn)
    ingest(conn, "evt_1")
    (c,) = store.claim(conn)
    assert store.fail(conn, c, error="HTTP 410", status_code=410, retry_in=None) == "dead"
    assert states(conn) == {"dead": 1}


def test_out_of_attempts_goes_to_dead(conn: db.Conn) -> None:
    setup_source(conn, max_attempts=2)
    ingest(conn, "evt_1")
    (c,) = store.claim(conn)
    assert store.fail(conn, c, error="timeout", retry_in=0) == "retry_scheduled"
    (c,) = store.claim(conn)
    assert store.fail(conn, c, error="timeout", retry_in=0) == "dead"
    assert store.claim(conn) == []


def test_crash_on_the_final_attempt_is_reaped(conn: db.Conn) -> None:
    setup_source(conn, max_attempts=1)
    ingest(conn, "evt_1")
    (c,) = store.claim(conn)
    assert store.reap_exhausted(conn) == 0  # lease still active: the worker may report back
    force_lease_expiry(conn, c.delivery_id)
    assert store.claim(conn) == []  # out of attempts, so never claimed again ...
    assert store.reap_exhausted(conn) == 1  # ... and the reaper dead-letters it
    assert states(conn) == {"dead": 1}


def test_claim_rejects_bad_arguments(conn: db.Conn) -> None:
    with pytest.raises(ValueError):
        store.claim(conn, batch=0)
    with pytest.raises(ValueError):
        store.claim(conn, lease_seconds=0)
