"""Hatchet under the harness: one task per webhook, which makes the HTTP call. Ingest triggers
it and the worker runs it, so both import it from here.

Written the way Hatchet's Python SDK (2.0.3) documents it: https://docs.hatchet.run

* The webhook id is the run's idempotency key. The engine claims the key in the transaction
  that creates the task; a second trigger with the same key is refused with the existing run's
  ID. Keys are shared by the whole tenant, hence the prefix; each run has a fresh database.
* An attempt may run for 8 s, the same budget as hookgate's lease; the SDK's default is 60 s.
  Past it, the engine fails the attempt and retries it, so this timeout is how Hatchet takes
  back the work of a worker that went silent. The engine's other way, reassigning the tasks of
  a worker whose heartbeat stopped, waits a fixed 30 s.
* One HTTP client per worker process, shared by its deliveries, so connections to the
  receiver are reused, as hookgate's worker reuses them.
* 12 attempts; the n-th retry waits 2^n s (2, 4, 8, ...), at most 60 s. Hatchet's backoff has
  no separate base, so the first retry waits 2 s, not 1 s.
"""

from __future__ import annotations

import os
import threading
from datetime import timedelta

import httpx
from hatchet_sdk import Context, Hatchet, TTLBasedIdempotencyConfig
from pydantic import BaseModel

TIMEOUT = httpx.Timeout(
    float(os.environ.get("HARNESS_READ_TIMEOUT", "2")),
    connect=float(os.environ.get("HARNESS_CONNECT_TIMEOUT", "1")),
)
SLOTS = int(os.environ.get("HARNESS_SLOTS", "8"))
LIMITS = httpx.Limits(max_connections=SLOTS, max_keepalive_connections=SLOTS)

hatchet = Hatchet()  # the token and the engine's address come from HATCHET_CLIENT_* variables

_client: httpx.Client | None = None
_client_lock = threading.Lock()


def client() -> httpx.Client:
    """The worker's one HTTP client, made on first use and shared by its threads."""
    global _client
    with _client_lock:
        if _client is None:
            _client = httpx.Client(timeout=TIMEOUT, limits=LIMITS, follow_redirects=False)
        return _client


class Delivery(BaseModel):
    event: str
    body: str


@hatchet.task(
    name="deliver",
    input_validator=Delivery,
    retries=11,
    backoff_factor=2.0,
    backoff_max=timedelta(seconds=60),
    execution_timeout=timedelta(seconds=float(os.environ.get("HARNESS_EXECUTION_TIMEOUT", "8"))),
    idempotency=TTLBasedIdempotencyConfig(
        key_expression='"deliver:" + input.event', ttl=timedelta(hours=24)
    ),
)
def deliver(input: Delivery, ctx: Context) -> dict[str, int]:
    response = client().post(
        os.environ["RECEIVER_URL"],
        content=input.body.encode(),
        headers={"content-type": "application/json", "webhook-id": input.event},
    )
    response.raise_for_status()
    return {"status": response.status_code}
