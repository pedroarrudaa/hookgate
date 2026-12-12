"""The harness's ingest for Absurd: verify the webhook, spawn its task once.

It does the same work as hookgate's ingest: check the signature, keep the webhook id so a
sender's retry is recognised, and answer 2xx only after the spawn is committed.

The webhook id is the task's idempotency key. Spawning with a key that already exists returns
the existing task and starts nothing (``absurd.spawn_task`` in the release's schema), so a
sender's retry is harmless even after the task has run. The SDK does not say which of the two
happened, so both are answered 202, as the DBOS ingest does.
"""

from __future__ import annotations

import contextlib
import json
import os
import threading
import time
from collections.abc import Callable, Iterable
from typing import Any

import psycopg
from absurd_sdk import Absurd
from names import MAX_ATTEMPTS, QUEUE, RETRY_STRATEGY, TASK

from harness import signing

SECRET = os.environ["SOURCE_SECRET"]
DATABASE_URL = os.environ["DATABASE_URL"]
_local = threading.local()


def _client() -> Absurd:
    client: Absurd | None = getattr(_local, "client", None)
    if client is None:
        client = _local.client = Absurd(DATABASE_URL, queue_name=QUEUE)
    return client


def _drop_client() -> None:
    client: Absurd | None = getattr(_local, "client", None)
    _local.client = None
    if client is not None:
        with contextlib.suppress(psycopg.Error):
            client.close()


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
        spawned = _client().spawn(
            TASK,
            {"event": webhook_id, "body": body.decode()},
            max_attempts=MAX_ATTEMPTS,
            retry_strategy=RETRY_STRATEGY,  # type: ignore[arg-type]
            queue=QUEUE,
            idempotency_key=webhook_id,
        )
    except psycopg.Error:
        _drop_client()
        return _answer(start_response, "503 Service Unavailable", {"error": "storage"})
    return _answer(start_response, "202 Accepted", {"task_id": str(spawned["task_id"])})
