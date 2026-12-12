"""The fault-injection harness: its parts on their own, then whole runs against real processes."""

import json
import os
import socket
import threading
import time
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, ClassVar

import httpx
import psycopg
import pytest
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from harness import report, scenarios, signing
from harness.__main__ import main as harness_main
from harness.metrics import measure
from harness.proxies import PostgresProxy, TcpProxy
from harness.receiver import CountingReceiver, Reception, url_for
from harness.systems.base import as_url
from harness.systems.hookgate import HookgateSystem
from harness.workload import Ack, send_events
from hookgate import db
from hookgate import signing as hookgate_signing


def test_harness_signatures_verify_with_hookgate() -> None:
    secret = signing.new_secret()
    body = b'{"id": "e1"}'
    now = int(time.time())
    headers = signing.headers(secret, "e1", now, body)
    key = hookgate_signing.decode_secret(secret)
    assert hookgate_signing.verify([key], headers, body, now=now) == "e1"


def test_harness_verifies_what_hookgate_signs_and_refuses_the_rest() -> None:
    secret = signing.new_secret()
    body = b'{"id": "e1"}'
    now = int(time.time())
    good = hookgate_signing.sign(hookgate_signing.decode_secret(secret), "e1", now, body)

    def check(msg_id: str = "e1", ts: int = now, sig: str = good, key: str = secret) -> bool:
        return signing.verify(key, msg_id, str(ts), sig, body, now=now)

    assert check()
    assert check(sig="v1,bm90IGl0 " + good)  # one of several signatures
    assert not check(msg_id="e2")
    assert not check(msg_id="")
    assert not check(ts=now - 301)  # outside the five-minute window
    assert not check(sig=good.replace("v1,", "v2,"))
    assert not check(key=signing.new_secret())


def test_measure_counts_missing_duplicates_and_recovery() -> None:
    acks = [Ack("a", 202, 0.0), Ack("b", 202, 0.0), Ack("c", 202, 0.0), Ack("d", 503, 0.0)]
    receptions = [
        Reception("a", 1.0),
        Reception("b", 2.0),
        Reception("a", 5.0),  # sent again after the fault
        Reception("a", 6.0),
        Reception("d", 7.0),  # not acknowledged, delivered anyway: fine, not lost
    ]
    m = measure(acks, receptions, fault_at=1.5)
    assert (m.sent, m.acknowledged, m.delivered) == (4, 3, 2)
    assert m.missing == ("c",)
    assert (m.duplicates, m.max_copies) == (2, 3)
    assert m.recovery_seconds is None  # not every acknowledged event arrived
    assert m.longest_wait_seconds is None


def test_measure_recovery_is_fault_to_first_arrival_of_the_last_event() -> None:
    acks = [Ack("a", 202, 0.0), Ack("b", 200, 0.0)]
    receptions = [Reception("a", 1.0), Reception("b", 4.0), Reception("b", 9.0)]
    m = measure(acks, receptions, fault_at=2.0)
    assert m.missing == ()
    assert m.recovery_seconds == 2.0  # b first arrived at 4.0; its copy at 9.0 is a duplicate
    assert m.longest_wait_seconds == 4.0  # b, acknowledged at 0.0


def test_longest_wait_runs_from_each_acknowledgement() -> None:
    # c is acknowledged after the fault and arrives 0.5 s later; a, acknowledged before it,
    # waits 6 s; b arrives before the sender hears its acknowledgement, which is no wait.
    acks = [Ack("a", 202, 1.0), Ack("b", 202, 2.0), Ack("c", 202, 5.0)]
    receptions = [Reception("b", 1.5), Reception("c", 5.5), Reception("a", 7.0)]
    m = measure(acks, receptions, fault_at=3.0)
    assert m.longest_wait_seconds == 6.0
    assert measure(acks, receptions[:2], fault_at=3.0).longest_wait_seconds is None


def _post(url: str, event: str) -> int:
    return httpx.post(url, content=json.dumps({"id": event}), timeout=5).status_code


def test_receiver_records_before_answering_and_holds_from_the_nth_request() -> None:
    receiver = CountingReceiver(hold_at=2).start()
    try:
        assert _post(receiver.url, "a") == 200
        statuses: list[int] = []
        held = threading.Thread(target=lambda: statuses.append(_post(receiver.url, "b")))
        held.start()
        assert receiver.triggered.wait(5)
        time.sleep(0.2)
        assert statuses == []  # still held, but already counted
        assert [r.event for r in receiver.snapshot()] == ["a", "b"]
        receiver.release()
        held.join(5)
        assert statuses == [200]
    finally:
        receiver.close()


def test_receiver_keeps_the_warmup_apart_and_never_holds_it() -> None:
    receiver = CountingReceiver(hold_at=1).start()
    try:
        assert _post(receiver.url, "warmup-s1") == 200  # answered at once, though hold_at=1
        assert receiver.wait_for_warmup("warmup-s1", 1)
        assert receiver.snapshot() == []
        assert not receiver.triggered.is_set()
    finally:
        receiver.close()


def test_receiver_does_not_count_a_request_cut_off_mid_body() -> None:
    receiver = CountingReceiver().start()
    try:
        port = int(receiver.url.split(":")[2].split("/")[0])
        with socket.create_connection(("127.0.0.1", port)) as s:
            s.sendall(b"POST /hook HTTP/1.1\r\nHost: x\r\nContent-Length: 100\r\n\r\n" + b'{"id": ')
        deadline = time.monotonic() + 5
        while receiver.cut_off == 0 and time.monotonic() < deadline:
            time.sleep(0.01)
        assert receiver.cut_off == 1
        assert receiver.snapshot() == []
    finally:
        receiver.close()


def test_summary_states_where_the_numbers_came_from(tmp_path: Path) -> None:
    acks = [Ack("a", 202, 0.0)]
    result = scenarios.RunResult(
        system="hookgate",
        fault="kill-worker",
        seed=1,
        events=1,
        fault_at_reception=1,
        measures=measure(acks, [Reception("a", 1.0), Reception("a", 3.0)], fault_at=0.5),
        settled_seconds=2.5,
        evidence={"results_fenced_out": 0},
    )
    env = report.environment({"hookgate": "abc123"}, ["python", "-m", "harness"])
    text = report.write(tmp_path, env, [result])
    assert "python -m harness" in text
    assert "System under test: hookgate." in text
    assert "| Worker restarts | Results fenced out |" in text
    row = "| kill-worker | 1 | 1 | 0 | 0 | 1 / 1 | 0.5 / 0.5 | 1.0 / 1.0 | 2.5 / 2.5 | - | 0 | 0 |"
    assert row in text
    raw = json.loads((tmp_path / "results.json").read_text())
    assert raw["runs"][0]["measures"]["duplicates"] == 1
    assert raw["environment"]["machine"]["logical_cpus"]


def test_recorded_command_hides_passwords_and_the_output_folder() -> None:
    argv = ["--database-url", "postgresql://u:secret@h/db", "--out", "/Users/someone/r", "--runs"]
    assert report.redact(argv) == [
        "--database-url",
        "postgresql://u:***@h/db",
        "--out",
        "<out>",
        "--runs",
    ]
    assert report.redact(["--out=/Users/someone/r"]) == ["--out=<out>"]


def test_as_url_keeps_every_part_of_the_connection() -> None:
    url = as_url("host=db port=6543 user=u password='p@ss word' dbname=d")
    assert url == "postgresql://u:p%40ss%20word@db:6543/d"


def test_unknown_fault_is_refused(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="unknown fault"):
        scenarios.run(
            HookgateSystem("postgresql://unused"), fault="x", seed=1, events=1, log_dir=tmp_path
        )


class _Flaky(BaseHTTPRequestHandler):
    """An ingest that fails a given number of times, then acknowledges."""

    failures: ClassVar[int] = 0
    seen: ClassVar[list[str]] = []

    def do_POST(self) -> None:
        self.rfile.read(int(self.headers["Content-Length"]))
        type(self).seen.append(self.headers["webhook-id"])
        status = 503 if len(type(self).seen) <= type(self).failures else 202
        self.send_response(status)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def log_message(self, format: str, *args: Any) -> None:
        pass


def test_sender_retries_with_the_same_webhook_id_until_acknowledged() -> None:
    _Flaky.failures, _Flaky.seen = 2, []
    server = ThreadingHTTPServer(("127.0.0.1", 0), _Flaky)
    threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02}).start()
    try:
        url = f"http://127.0.0.1:{server.server_address[1]}/"
        [ack] = send_events(url, signing.new_secret(), ["e1"])
    finally:
        server.shutdown()
        server.server_close()
    assert ack.acknowledged
    assert ack.attempts == 3
    assert _Flaky.seen == ["e1", "e1", "e1"]


def test_sender_keeps_to_its_rate() -> None:
    _Flaky.failures, _Flaky.seen = 0, []
    server = ThreadingHTTPServer(("127.0.0.1", 0), _Flaky)
    threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02}).start()
    try:
        url = f"http://127.0.0.1:{server.server_address[1]}/"
        started = time.monotonic()
        acks = send_events(url, signing.new_secret(), [f"e{i}" for i in range(6)], rate=20)
        elapsed = time.monotonic() - started
    finally:
        server.shutdown()
        server.server_close()
    assert all(a.acknowledged for a in acks)
    assert elapsed >= 5 / 20  # the sixth event goes out 0.25 s after the first


def test_tcp_proxy_partition_drops_everything_and_heal_lets_new_connections_through() -> None:
    receiver = CountingReceiver().start()
    proxy = TcpProxy(receiver.address)
    try:
        url = url_for(proxy.address)
        assert httpx.post(url, content=b'{"id": "a"}', timeout=2).status_code == 200
        proxy.partition()
        with pytest.raises(httpx.TimeoutException):
            httpx.post(url, content=b'{"id": "b"}', timeout=0.5)
        proxy.heal()
        assert httpx.post(url, content=b'{"id": "c"}', timeout=2).status_code == 200
        assert [r.event for r in receiver.snapshot()] == ["a", "c"]
    finally:
        proxy.close()
        receiver.close()


@pytest.fixture
def proxied(database_url: str, conn: db.Conn) -> Iterator[tuple[PostgresProxy, str]]:
    params = conninfo_to_dict(database_url)
    proxy = PostgresProxy((str(params["host"]), int(params["port"] or 5432)))
    host, port = proxy.address
    yield proxy, make_conninfo(database_url, host=host, port=str(port))
    proxy.close()


def test_postgres_proxy_cuts_a_connection_right_after_its_commit(
    proxied: tuple[PostgresProxy, str], conn: db.Conn
) -> None:
    proxy, url = proxied
    conn.execute("CREATE TABLE probe (n int)")
    with psycopg.connect(url, autocommit=True) as through:
        through.execute("SELECT 1")
        proxy.arm()
        with pytest.raises(psycopg.OperationalError), through.transaction():
            through.execute("INSERT INTO probe VALUES (1)")
    # The client was never told, but the transaction is durable.
    row = conn.execute("SELECT count(*) AS n FROM probe").fetchone()
    assert row is not None and row["n"] == 1
    assert proxy.commits_cut == 1
    # Each armed connection is cut once; connections opened later are left alone.
    with psycopg.connect(url, autocommit=True) as later, later.transaction():
        later.execute("INSERT INTO probe VALUES (2)")
    assert proxy.commits_cut == 1


def test_postgres_proxy_cuts_after_a_statement_that_commits_on_its_own(
    proxied: tuple[PostgresProxy, str], conn: db.Conn
) -> None:
    proxy, url = proxied
    conn.execute("CREATE TABLE probe (n int)")
    with psycopg.connect(url, autocommit=True) as through:
        through.execute("SELECT 1")
        proxy.arm()
        # A statement that fails commits nothing: the connection is left alone.
        with pytest.raises(psycopg.errors.UndefinedTable):
            through.execute("INSERT INTO missing VALUES (1)")
        with pytest.raises(psycopg.OperationalError):
            through.execute("INSERT INTO probe VALUES (1)")
    row = conn.execute("SELECT count(*) AS n FROM probe").fetchone()
    assert row is not None and row["n"] == 1
    assert proxy.commits_cut == 1


def test_restart_postgres_without_a_container_is_a_usage_error() -> None:
    with pytest.raises(SystemExit) as exc:
        harness_main(["--database-url", "postgresql://unused", "--fault", "restart-postgres"])
    assert exc.value.code == 2


# Whole runs: real hookgate processes, a real PostgreSQL, real signals. The timeouts are short
# so a run takes seconds; the lease is the smallest the worker accepts for them.
def _system(database_url: str) -> HookgateSystem:
    return HookgateSystem(database_url, connect_timeout=0.3, read_timeout=0.3, lease_seconds=5.6)


def test_kill_worker_loses_nothing_and_resends_what_was_in_flight(
    database_url: str, tmp_path: Path
) -> None:
    result = scenarios.run(
        _system(database_url), fault="kill-worker", seed=3, events=30, log_dir=tmp_path
    )
    m = result.measures
    assert m.acknowledged == 30
    assert m.missing == ()
    # The receiver had counted the requests the killed worker was waiting on; its replacement
    # sends them again once their leases expire.
    assert m.duplicates >= 1
    assert m.max_copies == 2
    assert len(result.receptions) == 30 + m.duplicates  # the raw timeline has every request
    # Every second copy comes from the replacement, which starts after the fault. (Not "a lease
    # after the fault": the lease started at the claim, a little before the fault.)
    assert result.fault_at_seconds is not None
    seen: set[str] = set()
    for event, at in result.receptions:
        if event in seen:
            assert at >= result.fault_at_seconds
        seen.add(event)


def test_pause_worker_results_from_the_paused_worker_are_fenced_out(
    database_url: str, tmp_path: Path
) -> None:
    result = scenarios.run(
        _system(database_url), fault="pause-worker", seed=4, events=30, log_dir=tmp_path
    )
    assert result.measures.missing == ()
    assert result.measures.duplicates >= 1
    assert result.evidence["results_fenced_out"] >= 1


def test_drop_after_commit_loses_nothing(database_url: str, tmp_path: Path) -> None:
    result = scenarios.run(
        _system(database_url), fault="drop-after-commit", seed=5, events=30, log_dir=tmp_path
    )
    assert result.measures.acknowledged == 30
    assert result.measures.missing == ()
    # At least the worker's connection: it commits the results it was waiting for.
    assert result.commits_cut is not None and result.commits_cut >= 1


def test_partition_resends_what_the_receiver_got_but_never_answered(
    database_url: str, tmp_path: Path
) -> None:
    result = scenarios.run(
        _system(database_url),
        fault="partition",
        seed=6,
        events=30,
        log_dir=tmp_path,
        partition_seconds=2.0,
    )
    assert result.measures.missing == ()
    assert result.measures.duplicates >= 1
    assert result.fault_seconds is not None and result.fault_seconds >= 2.0


# Stops and starts the PostgreSQL server: only with a container named for it.
POSTGRES_CONTAINER = os.environ.get("HOOKGATE_TEST_POSTGRES_CONTAINER", "")


@pytest.mark.skipif(not POSTGRES_CONTAINER, reason="set HOOKGATE_TEST_POSTGRES_CONTAINER")
def test_restart_postgres_loses_nothing(database_url: str, tmp_path: Path) -> None:
    result = scenarios.run(
        _system(database_url),
        fault="restart-postgres",
        seed=7,
        events=30,
        log_dir=tmp_path,
        postgres_container=POSTGRES_CONTAINER,
        postgres_down_seconds=2.0,
    )
    assert result.measures.acknowledged == 30
    assert result.measures.missing == ()
    assert result.fault_seconds is not None and result.fault_seconds >= 2.0
