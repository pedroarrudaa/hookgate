import io
import json
from typing import Any
from wsgiref.util import setup_testing_defaults

import psycopg
import pytest

from hookgate import db, signing, store
from hookgate.ingest import IngestApp

pytestmark = pytest.mark.db

SECRET = "whsec_" + "c2VjcmV0LWtleS1mb3ItdGVzdHMtMDEyMzQ1Njc4OQ=="
NOW = 1_765_000_000


class OneConnection:
    def __init__(self, conn: db.Conn) -> None:
        self.conn = conn
        self.discarded = 0

    def get(self) -> db.Conn:
        return self.conn

    def discard(self) -> None:
        self.discarded += 1


class BrokenStorage:
    discarded = 0

    def get(self) -> db.Conn:
        raise psycopg.OperationalError("connection refused")

    def discard(self) -> None:
        self.discarded += 1


def call(
    app: IngestApp,
    path: str = "/webhooks/billing",
    *,
    method: str = "POST",
    body: bytes = b'{"amount": 42}',
    headers: dict[str, str] | None = None,
    content_length: str | None = None,
) -> tuple[int, dict[str, str], dict[str, Any]]:
    environ: dict[str, Any] = {
        "REQUEST_METHOD": method,
        "PATH_INFO": path,
        "CONTENT_TYPE": "application/json",
        "CONTENT_LENGTH": str(len(body)) if content_length is None else content_length,
        "wsgi.input": io.BytesIO(body),
    }
    for name, value in (headers or {}).items():
        environ["HTTP_" + name.upper().replace("-", "_")] = value
    setup_testing_defaults(environ)
    seen: dict[str, Any] = {}

    def start_response(status: str, response_headers: list[tuple[str, str]]) -> None:
        seen["status"] = int(status.split()[0])
        seen["headers"] = dict(response_headers)

    payload = b"".join(app(environ, start_response))
    return seen["status"], seen["headers"], json.loads(payload)


def signed(msg_id: str, body: bytes = b'{"amount": 42}', ts: int = NOW) -> dict[str, str]:
    return signing.signature_headers(signing.decode_secret(SECRET), msg_id, ts, body)


@pytest.fixture
def app(conn: db.Conn) -> IngestApp:
    store.create_source(conn, "billing", [SECRET])
    store.add_destination(conn, "billing", "https://a.example.test/hook", SECRET)
    store.add_destination(conn, "billing", "https://b.example.test/hook", SECRET)
    return IngestApp(OneConnection(conn), max_body_bytes=1000, clock=lambda: NOW)


def count(conn: db.Conn, table: str) -> int:
    row = conn.execute(f"SELECT count(*) AS n FROM {table}").fetchone()  # noqa: S608
    assert row is not None
    return int(row["n"])


def test_valid_webhook_is_stored_and_fanned_out(app: IngestApp, conn: db.Conn) -> None:
    status, _, body = call(app, headers=signed("msg_1"))
    assert status == 202
    assert body["duplicate"] is False
    event = conn.execute("SELECT external_id, payload, content_type FROM events").fetchone()
    assert event is not None
    assert (event["external_id"], bytes(event["payload"])) == ("msg_1", b'{"amount": 42}')
    assert event["content_type"] == "application/json"
    assert count(conn, "deliveries") == 2


def test_sender_retry_is_acknowledged_without_a_second_event(app: IngestApp, conn: db.Conn) -> None:
    first = call(app, headers=signed("msg_1"))
    second = call(app, headers=signed("msg_1"))
    assert (first[0], second[0]) == (202, 200)
    assert second[2] == {"event_id": first[2]["event_id"], "duplicate": True}
    assert count(conn, "events") == 1
    assert count(conn, "deliveries") == 2


@pytest.mark.parametrize(
    ("headers", "reason"),
    [
        ({}, "invalid webhook-id"),
        (
            {**signed("msg_1"), "webhook-signature": signed("msg_2")["webhook-signature"]},
            "signature mismatch",
        ),
        (signed("msg_1", ts=NOW - 301), "timestamp outside tolerance"),
        (signed("msg_1", body=b'{"amount": 43}'), "signature mismatch"),
    ],
)
def test_invalid_webhooks_are_rejected_and_not_stored(
    app: IngestApp, conn: db.Conn, headers: dict[str, str], reason: str
) -> None:
    status, _, body = call(app, headers=headers)
    assert status == 401
    assert body == {"error": reason}
    assert count(conn, "events") == 0


def test_unknown_source_and_other_paths_are_not_found(app: IngestApp) -> None:
    assert call(app, "/webhooks/payroll", headers=signed("msg_1"))[0] == 404
    assert call(app, "/webhooks/Not_Valid!", headers=signed("msg_1"))[0] == 404
    assert call(app, "/admin", headers=signed("msg_1"))[0] == 404


def test_only_post_is_allowed(app: IngestApp) -> None:
    status, headers, _ = call(app, method="GET", body=b"")
    assert status == 405
    assert headers["Allow"] == "POST"


def test_body_size_is_checked_before_reading(app: IngestApp, conn: db.Conn) -> None:
    status, _, _ = call(app, headers=signed("msg_1"), content_length="1001")
    assert status == 413
    assert count(conn, "events") == 0


@pytest.mark.parametrize(("length", "expected"), [("", 411), ("12a", 400), ("999", 400)])
def test_bad_content_length(app: IngestApp, length: str, expected: int) -> None:
    assert call(app, headers=signed("msg_1"), content_length=length)[0] == expected


def test_storage_failure_answers_503_so_the_sender_retries() -> None:
    storage = BrokenStorage()
    app = IngestApp(storage, clock=lambda: NOW)
    status, headers, _ = call(app, headers=signed("msg_1"))
    assert status == 503
    assert headers["Retry-After"] == "5"
    assert storage.discarded == 1


def test_rotation_accepts_the_old_secret(conn: db.Conn) -> None:
    new = "whsec_" + "bmV3LXNlY3JldC1rZXktZm9yLXRlc3RzLTAxMjM0NTY3"
    store.create_source(conn, "billing", [new, SECRET])
    app = IngestApp(OneConnection(conn), clock=lambda: NOW)
    assert call(app, headers=signed("msg_1"))[0] == 202
