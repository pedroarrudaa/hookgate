"""DBOS under the harness: a worker that runs one workflow per webhook, whose one step makes
the HTTP call.

Written the way DBOS's documentation (3.7) describes:

* Webhooks wait in a queue. Each worker runs up to 8 workflows from it at once and polls it
  every 0.1 s, as hookgate polls its table; DBOS's default is 1 s (``dbos/_queue.py``).
  https://docs.dbos.dev/python/reference/queues
* The HTTP call is a step with retries: 12 attempts, waiting 1 s and doubling.
  https://docs.dbos.dev/python/tutorials/step-tutorial#configurable-retries
* Each worker has a stable executor ID, its name under the harness, so a worker restarted after
  a crash recovers its own pending workflows. Without DBOS Conductor, nothing else recovers
  them: the docs say to recover only executors known to have stopped.
  https://docs.dbos.dev/production/workflow-recovery#recovery-without-conductor
* The application version is fixed, because a worker recovers only workflows of its own
  version.
"""

from __future__ import annotations

import os
import threading

import httpx
from dbos import DBOS, DBOSConfig
from names import APP, QUEUE, VERSION

TIMEOUT = httpx.Timeout(
    float(os.environ.get("HARNESS_READ_TIMEOUT", "2")),
    connect=float(os.environ.get("HARNESS_CONNECT_TIMEOUT", "1")),
)

config: DBOSConfig = {
    "name": APP,
    "system_database_url": os.environ["DATABASE_URL"],
    "executor_id": os.environ.get("HARNESS_WORKER_NAME", "local"),
    "application_version": VERSION,
}
DBOS(config=config)


@DBOS.step(retries_allowed=True, max_attempts=12, interval_seconds=1.0, backoff_rate=2.0)
def post(event: str, body: str) -> None:
    with httpx.Client(timeout=TIMEOUT, follow_redirects=False) as client:
        response = client.post(
            os.environ["RECEIVER_URL"],
            content=body.encode(),
            headers={"content-type": "application/json", "webhook-id": event},
        )
    response.raise_for_status()


@DBOS.workflow(name="deliver")
def deliver(event: str, body: str) -> None:
    post(event, body)


if __name__ == "__main__":
    DBOS.launch()
    # A queue's configuration lives in the system database, so it is registered once DBOS is up.
    DBOS.register_queue(
        QUEUE,
        worker_concurrency=int(os.environ.get("HARNESS_CONCURRENCY", "8")),
        polling_interval_sec=float(os.environ.get("HARNESS_POLL_INTERVAL", "0.1")),
    )
    threading.Event().wait()
