import socket
import threading
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import psycopg
import pytest

from hookgate import db, signing, store
from hookgate.ingest import IngestApp
from hookgate.worker import Worker, WorkerConfig, classify
from tests.conftest import force_lease_expiry, make_due
from tests.test_ingest import OneConnection, call, signed

pytestmark = pytest.mark.db

SECRET = "whsec_" + "ZGVzdGluYXRpb24tc2lnbmluZy1rZXktZm9yLXRlc3Rz"
FAST = WorkerConfig(
    concurrency=4, lease_seconds=10, connect_timeout=0.5, read_timeout=1.0, poll_interval=0.02
)


@dataclass
class Received:
    path: str
    headers: dict[str, str]
    body: bytes


class Receiver:
    """A local HTTP receiver that answers with scripted status codes and records requests."""

    def __init__(self) -> None:
        self.statuses: list[int] = []  # popped one per request; 200 once empty
        self.delay = 0.0
        self.requests: list[Received] = []
        self.max_concurrent = 0
        self._active = 0
        self._lock = threading.Lock()
        receiver = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                body = self.rfile.read(int(self.headers["Content-Length"]))
                with receiver._lock:
                    receiver.requests.append(
                        Received(self.path, {k.lower(): v for k, v in self.headers.items()}, body)
                    )
                    receiver._active += 1
                    receiver.max_concurrent = max(receiver.max_concurrent, receiver._active)
                    status = receiver.statuses.pop(0) if receiver.statuses else 200
                time.sleep(receiver.delay)
                with receiver._lock:
                    receiver._active -= 1
                try:
                    self.send_response(status)
                    if 300 <= status < 400:
                        self.send_header("Location", "/elsewhere")
                    self.send_header("Content-Length", "2")
                    self.end_headers()
                    self.wfile.write(b"ok")
                except OSError:
                    pass  # the worker timed out and closed the connection

            def log_message(self, format: str, *args: Any) -> None:
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}/hook"
        self._thread = threading.Thread(
            target=self.server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        self._thread.start()

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture
def receiver() -> Iterator[Receiver]:
    r = Receiver()
    yield r
    r.close()


def setup(conn: db.Conn, url: str, *, events: int = 1, max_attempts: int = 12) -> list[int]:
    store.create_source(conn, "billing", [SECRET])
    store.add_destination(conn, "billing", url, SECRET, max_attempts=max_attempts)
    return [
        store.ingest(
            conn, source_id="billing", external_id=f"msg_{i}", payload=b'{"n": %d}' % i
        ).event_id
        for i in range(events)
    ]


def delivery(conn: db.Conn) -> dict[str, Any]:
    row = conn.execute(
        "SELECT id, state::text, attempts, last_error, next_attempt_at > now() AS later"
        " FROM deliveries"
    ).fetchone()
    assert row is not None
    return dict(row)


def drain(connect: Callable[[], db.Conn], config: WorkerConfig = FAST, **kwargs: Any) -> None:
    Worker(connect, config, **kwargs).run(threading.Event(), until_idle=True)


def test_response_classes() -> None:
    assert [classify(s) for s in (200, 204, 299)] == ["delivered"] * 3
    assert classify(410) == "give_up"
    assert [classify(s) for s in (301, 307, 400, 404, 429, 500, 503)] == ["retry"] * 7


def test_delivers_a_signed_request_the_receiver_can_verify(
    connect: Callable[[], db.Conn], conn: db.Conn, receiver: Receiver
) -> None:
    [event_id] = setup(conn, receiver.url)
    drain(connect)

    assert delivery(conn)["state"] == "delivered"
    [got] = receiver.requests
    key = signing.decode_secret(SECRET)
    assert signing.verify([key], got.headers, got.body, now=int(time.time())) == f"evt_{event_id}"
    assert got.body == b'{"n": 0}'
    assert got.headers["content-type"] == "application/json"
    assert got.headers["user-agent"].startswith("hookgate/")


@pytest.mark.parametrize("status", [500, 503, 429, 404, 400])
def test_other_statuses_are_retried_later(
    connect: Callable[[], db.Conn], conn: db.Conn, receiver: Receiver, status: int
) -> None:
    setup(conn, receiver.url)
    receiver.statuses = [status]
    drain(connect)
    d = delivery(conn)
    assert (d["state"], d["attempts"], d["last_error"], d["later"]) == (
        "pending",
        1,
        f"HTTP {status}",
        True,
    )


def test_gone_is_dead_lettered_at_once(
    connect: Callable[[], db.Conn], conn: db.Conn, receiver: Receiver
) -> None:
    setup(conn, receiver.url)
    receiver.statuses = [410]
    drain(connect)
    assert (delivery(conn)["state"], delivery(conn)["last_error"]) == ("dead", "HTTP 410")


def test_redirects_are_not_followed(
    connect: Callable[[], db.Conn], conn: db.Conn, receiver: Receiver
) -> None:
    setup(conn, receiver.url)
    receiver.statuses = [307]
    drain(connect)
    assert [r.path for r in receiver.requests] == ["/hook"]
    assert (delivery(conn)["state"], delivery(conn)["last_error"]) == ("pending", "HTTP 307")


def test_a_slow_receiver_times_out_and_is_retried(
    connect: Callable[[], db.Conn], conn: db.Conn, receiver: Receiver
) -> None:
    setup(conn, receiver.url)
    receiver.delay = 2.0  # longer than FAST.read_timeout
    started = time.monotonic()
    drain(connect)
    assert time.monotonic() - started < 2.0
    d = delivery(conn)
    assert d["state"] == "pending"
    assert d["last_error"].startswith("timeout")


def test_an_unreachable_receiver_is_retried(connect: Callable[[], db.Conn], conn: db.Conn) -> None:
    with socket.socket() as s:  # a port nobody listens on once the socket is closed
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    setup(conn, f"http://127.0.0.1:{port}/hook")
    drain(connect)
    d = delivery(conn)
    assert d["state"] == "pending"
    assert d["last_error"].startswith("ConnectError")


def test_each_attempt_is_signed_again_with_the_same_id(
    connect: Callable[[], db.Conn], conn: db.Conn, receiver: Receiver
) -> None:
    [event_id] = setup(conn, receiver.url)
    receiver.statuses = [503, 200]
    times = iter([1_765_000_000.0, 1_765_003_600.0])
    worker = Worker(connect, FAST, clock=lambda: next(times))

    worker.run(threading.Event(), until_idle=True)
    make_due(conn, delivery(conn)["id"])
    worker.run(threading.Event(), until_idle=True)

    assert delivery(conn)["state"] == "delivered"
    first, second = receiver.requests
    assert first.headers["webhook-id"] == second.headers["webhook-id"] == f"evt_{event_id}"
    assert (
        int(second.headers["webhook-timestamp"]) - int(first.headers["webhook-timestamp"]) == 3600
    )
    key = signing.decode_secret(SECRET)
    for r, ts in ((first, 1_765_000_000), (second, 1_765_003_600)):
        assert signing.verify([key], r.headers, r.body, now=ts) == f"evt_{event_id}"


def test_out_of_attempts_is_dead_lettered(
    connect: Callable[[], db.Conn], conn: db.Conn, receiver: Receiver
) -> None:
    setup(conn, receiver.url, max_attempts=2)
    receiver.statuses = [500, 500]
    drain(connect)
    make_due(conn, delivery(conn)["id"])
    drain(connect)
    d = delivery(conn)
    assert (d["state"], d["attempts"], d["last_error"]) == ("dead", 2, "HTTP 500")


def test_never_more_requests_in_flight_than_concurrency(
    connect: Callable[[], db.Conn], conn: db.Conn, receiver: Receiver
) -> None:
    setup(conn, receiver.url, events=12)
    receiver.delay = 0.1
    drain(connect)
    states = conn.execute("SELECT DISTINCT state::text FROM deliveries").fetchall()
    assert [r["state"] for r in states] == ["delivered"]
    assert len(receiver.requests) == 12
    assert receiver.max_concurrent == FAST.concurrency


def test_stop_finishes_in_flight_work_and_returns(
    connect: Callable[[], db.Conn], conn: db.Conn, receiver: Receiver
) -> None:
    setup(conn, receiver.url)
    receiver.delay = 0.3
    stop = threading.Event()
    t = threading.Thread(target=Worker(connect, FAST).run, args=(stop,))
    t.start()
    deadline = time.monotonic() + 5
    while not receiver.requests and time.monotonic() < deadline:
        time.sleep(0.01)
    stop.set()  # while the request is still in flight
    t.join(timeout=5)
    assert not t.is_alive()
    assert delivery(conn)["state"] == "delivered"


def _wait_for(condition: Callable[[], bool], timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.01)


def test_a_result_held_through_a_database_outage_is_recorded_not_sent_again(
    connect: Callable[[], db.Conn], conn: db.Conn, receiver: Receiver
) -> None:
    # Found by the harness (restart-postgres): after an outage longer than the lease, the
    # worker claimed its own expired deliveries, and sent them again, before recording the
    # results it already held.
    setup(conn, receiver.url)
    receiver.delay = 0.3
    down = threading.Event()
    opened: list[db.Conn] = []

    def flaky_connect() -> db.Conn:
        if down.is_set():
            raise psycopg.OperationalError("the database is down")
        opened.append(connect())
        return opened[-1]

    stop = threading.Event()
    t = threading.Thread(target=Worker(flaky_connect, FAST).run, args=(stop,))
    t.start()
    _wait_for(lambda: len(receiver.requests) == 1)
    down.set()
    for c in opened:
        c.close()  # the outage ends the worker's session while its request is in flight
    time.sleep(0.5)  # the answer arrives; the worker holds it and cannot record it
    force_lease_expiry(conn, delivery(conn)["id"])  # the outage outlasts the lease
    down.clear()
    _wait_for(lambda: delivery(conn)["state"] == "delivered")
    stop.set()
    t.join(timeout=5)
    assert len(receiver.requests) == 1
    rows = conn.execute("SELECT accepted FROM delivery_attempts").fetchall()
    assert [r["accepted"] for r in rows] == [True]


def test_a_result_whose_recording_fails_is_kept_and_recorded_after_reconnecting(
    connect: Callable[[], db.Conn], conn: db.Conn, receiver: Receiver
) -> None:
    # Found by the harness (restart-postgres): the server shut down while the worker was
    # recording a result. The worker dropped the result, and the delivery was sent again.
    setup(conn, receiver.url)
    receiver.delay = 0.5
    down = threading.Event()

    def flaky_connect() -> db.Conn:
        if down.is_set():
            raise psycopg.OperationalError("the database is down")
        return connect()

    # One request at a time, so the worker uses its connection next to record the answer.
    one_at_a_time = WorkerConfig(
        concurrency=1, lease_seconds=10, connect_timeout=0.5, read_timeout=1.0, poll_interval=0.02
    )
    stop = threading.Event()
    t = threading.Thread(target=Worker(flaky_connect, one_at_a_time).run, args=(stop,))
    t.start()
    _wait_for(lambda: len(receiver.requests) == 1)
    down.set()
    conn.execute(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
        " WHERE datname = current_database() AND pid <> pg_backend_pid()"
    )
    time.sleep(1.0)  # the answer arrives; recording it fails; reconnecting fails
    force_lease_expiry(conn, delivery(conn)["id"])  # the outage outlasts the lease
    down.clear()
    _wait_for(lambda: delivery(conn)["state"] == "delivered")
    stop.set()
    t.join(timeout=5)
    assert len(receiver.requests) == 1
    rows = conn.execute("SELECT accepted FROM delivery_attempts").fetchall()
    assert [r["accepted"] for r in rows] == [True]


def test_lease_must_outlast_a_request() -> None:
    with pytest.raises(ValueError, match="lease_seconds must be at least 30"):
        WorkerConfig(lease_seconds=29, connect_timeout=5, read_timeout=20)
    WorkerConfig(lease_seconds=30, connect_timeout=5, read_timeout=20)


def test_end_to_end_from_sender_to_receiver(
    connect: Callable[[], db.Conn], conn: db.Conn, receiver: Receiver
) -> None:
    source_secret = "whsec_" + "c2VjcmV0LWtleS1mb3ItdGVzdHMtMDEyMzQ1Njc4OQ=="
    store.create_source(conn, "billing", [source_secret])
    store.add_destination(conn, "billing", receiver.url, SECRET)
    now = int(time.time())
    app = IngestApp(OneConnection(conn), clock=lambda: now)

    status, _, body = call(app, headers=signed("msg_1", ts=now))
    assert status == 202
    drain(connect)

    [got] = receiver.requests
    assert got.body == b'{"amount": 42}'
    assert got.headers["webhook-id"] == f"evt_{body['event_id']}"
    assert delivery(conn)["state"] == "delivered"
