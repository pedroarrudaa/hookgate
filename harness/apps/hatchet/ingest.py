"""The harness's ingest for Hatchet: verify the webhook, trigger its run once.

It does the same work as hookgate's ingest: check the signature, keep the webhook id so a
sender's retry is recognised, and answer 2xx only after the trigger is committed.

The trigger returns once the engine has committed the run together with its idempotency key
(the webhook id). A trigger whose key exists is refused with the existing run's ID, so a
sender's retry is answered 202 again and starts nothing. The client tries each trigger once
(``HATCHET_CLIENT_TENACITY_MAX_ATTEMPTS=1``; the SDK's default is 5 attempts with backoff), so
ingest answers 503 at once when the engine cannot store the run, as hookgate's does.
"""

from __future__ import annotations

import json
import os
import time
import traceback
from collections.abc import Callable, Iterable
from typing import Any

from deliver import Delivery, deliver
from hatchet_sdk import IdempotencyCollisionError

from harness import signing

SECRET = os.environ["SOURCE_SECRET"]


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
        run = deliver.run(Delivery(event=webhook_id, body=body.decode()), wait_for_result=False)
        run_id = run.workflow_run_id
    except IdempotencyCollisionError as collision:  # triggered before: already stored
        run_id = collision.existing_run_external_id
    except Exception:
        traceback.print_exc()
        return _answer(start_response, "503 Service Unavailable", {"error": "storage"})
    return _answer(start_response, "202 Accepted", {"run_id": str(run_id)})
