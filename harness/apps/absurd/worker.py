"""Absurd under the harness: one task per webhook, whose one step makes the HTTP call.

Written the way Absurd's Python SDK (0.5.1) documents it:
https://github.com/earendil-works/absurd/tree/0.5.1/sdks/python

* A worker claims a task for 8 s, the same budget as hookgate's lease; the SDK's default is
  120 s. A worker that finds a claim expired when it looks for work fails that run and schedules
  the next attempt, after the retry strategy's delay; each expiry uses up one of the task's
  attempts (``absurd.claim_task`` in the release's schema).
* Each worker runs up to 8 tasks at once and polls every 0.1 s, as hookgate polls; the SDK's
  default is 0.25 s.
* 12 attempts, the next one 1 s after a failure and doubling (``names.py``, set at spawn).
"""

from __future__ import annotations

import os
from typing import Any

import httpx
from absurd_sdk import Absurd
from names import QUEUE, TASK

TIMEOUT = httpx.Timeout(
    float(os.environ.get("HARNESS_READ_TIMEOUT", "2")),
    connect=float(os.environ.get("HARNESS_CONNECT_TIMEOUT", "1")),
)

app = Absurd(os.environ["DATABASE_URL"], queue_name=QUEUE)


@app.register_task(name=TASK)
def deliver(params: Any, ctx: Any) -> Any:
    @ctx.run_step("post")
    def posted() -> int:
        with httpx.Client(timeout=TIMEOUT, follow_redirects=False) as client:
            response = client.post(
                os.environ["RECEIVER_URL"],
                content=params["body"].encode(),
                headers={"content-type": "application/json", "webhook-id": params["event"]},
            )
        response.raise_for_status()
        return response.status_code

    return {"status": posted}


if __name__ == "__main__":
    app.start_worker(
        worker_id=os.environ.get("HARNESS_WORKER_NAME"),
        claim_timeout=int(os.environ.get("HARNESS_CLAIM_TIMEOUT", "8")),
        concurrency=int(os.environ.get("HARNESS_CONCURRENCY", "8")),
        poll_interval=float(os.environ.get("HARNESS_POLL_INTERVAL", "0.1")),
    )
