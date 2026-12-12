"""The harness's ingest for Procrastinate: verify the webhook, store it once, defer one job.

It does the same work as hookgate's ingest: check the signature, keep the webhook id so a
sender's retry is recognised, and answer 2xx only after the job is committed.

Procrastinate's ``queueing_lock`` only stops a second job while the first is still waiting,
so it cannot make a retry harmless once the job has run. Instead, the job is deferred on our
own connection, in one transaction with a row keyed by the webhook id, as the docs describe
for a transactional outbox:
https://procrastinate.readthedocs.io/en/stable/howto/production/external_connection.html
"""

from __future__ import annotations

import json
import os
import threading
import time
from collections.abc import Callable, Iterable
from typing import Any

import psycopg
from tasks import app, deliver

from harness import signing

app.open()
SECRET = os.environ["SOURCE_SECRET"]
DATABASE_URL = os.environ["DATABASE_URL"]
_local = threading.local()


def _connection() -> psycopg.Connection[Any]:
    conn: psycopg.Connection[Any] | None = getattr(_local, "conn", None)
    if conn is None or conn.closed or conn.broken:
        conn = _local.conn = psycopg.connect(DATABASE_URL, autocommit=True)
    return conn


def _answer(
    start_response: Callable[..., Any], status: str, payload: dict[str, Any]
) -> Iterable[bytes]:
    body = json.dumps(payload).encode()
    start_response(
        status, [("Content-Type", "application/json"), ("Content-Length", str(len(body)))]
    )
    return [body]


def application(environ: dict[str, Any], start_response: Callable[..., Any]) -> Iterable[bytes]:
    if environ["REQUEST_METHOD"] != "POST":
        return _answer(start_response, "405 Method Not Allowed", {"error": "POST only"})
    body = environ["wsgi.input"].read(int(environ.get("CONTENT_LENGTH") or 0))
    webhook_id = environ.get("HTTP_WEBHOOK_ID", "")
    if not signing.verify(
        SECRET,
        webhook_id,
        environ.get("HTTP_WEBHOOK_TIMESTAMP", ""),
        environ.get("HTTP_WEBHOOK_SIGNATURE", ""),
        body,
        now=int(time.time()),
    ):
        return _answer(start_response, "401 Unauthorized", {"error": "bad signature"})
    try:
        conn = _connection()
        with conn.transaction():
            new = conn.execute(
                "INSERT INTO harness_inbox (webhook_id) VALUES (%s)"
                " ON CONFLICT DO NOTHING RETURNING webhook_id",
                (webhook_id,),
            ).fetchone()
            if new:
                deliver.configure(connection=conn).defer(event=webhook_id, body=body.decode())
    except psycopg.Error:
        _local.conn = None
        return _answer(start_response, "503 Service Unavailable", {"error": "storage"})
    if new:
        return _answer(start_response, "202 Accepted", {"duplicate": False})
    return _answer(start_response, "200 OK", {"duplicate": True})
