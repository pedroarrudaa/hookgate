"""The harness's ingest for DBOS: verify the webhook, enqueue its workflow once.

It does the same work as hookgate's ingest: check the signature, keep the webhook id so a
sender's retry is recognised, and answer 2xx only after the enqueue is committed.

The webhook id is the workflow ID. Enqueuing an ID that already exists returns the existing
workflow and starts nothing, whatever its status, so a sender's retry is harmless even after
the workflow has run:
https://docs.dbos.dev/python/reference/client#enqueue

The client is told not to wait for a lost database (``retry_connection_errors=False``): ingest
answers 503 at once, as hookgate's does, and the sender tries again. DBOS does not say whether
the ID was new, so ingest answers 202 either way.
"""

from __future__ import annotations

import json
import os
import time
import traceback
from collections.abc import Callable, Iterable
from typing import Any

from dbos import DBOSClient
from names import APP, QUEUE, VERSION

from harness import signing

SECRET = os.environ["SOURCE_SECRET"]
client = DBOSClient(
    system_database_url=os.environ["DATABASE_URL"],
    application_name=APP,
    retry_connection_errors=False,
)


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
        client.enqueue(
            {
                "queue_name": QUEUE,
                "workflow_name": "deliver",
                "workflow_id": webhook_id,
                "app_version": VERSION,
            },
            webhook_id,
            body.decode(),
        )
    except Exception:
        traceback.print_exc()
        return _answer(start_response, "503 Service Unavailable", {"error": "storage"})
    return _answer(start_response, "202 Accepted", {"workflow_id": webhook_id})
