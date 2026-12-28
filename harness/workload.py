"""The sender: signed webhooks to the system's ingest, and a record of which were acknowledged.

An acknowledgement (a 2xx) is the system's promise to deliver. The sender behaves like a real
webhook sender: when ingest answers 5xx or 429, or does not answer, it tries again with the
same webhook id (signed afresh), up to a deadline. A system that stored an event but could not
say so is then asked again, and has to recognise the id rather than store the event twice.

Only acknowledged events count when the harness looks for lost work: an event never
acknowledged was never promised.

With a rate, the sender keeps a schedule: event ``i`` goes out no earlier than ``i / rate``
seconds after the first. A fixed rate, below what every system under test can take, makes the
workload the same for all of them, so a fault lands at the same point of it whichever system is
measured. Without one, the sender goes as fast as ingest answers, and a fault that fires at the
receiver's ``n``-th request finds the sender finished for a system that delivers slowly and
still sending for one that delivers fast. The sender is sequential: a slow answer or a retry
delays the events behind it, which then go out as fast as ingest answers until they are back on
schedule.
"""

from __future__ import annotations

import json
import time
from collections.abc import Sequence
from dataclasses import dataclass

import httpx

from harness import signing

RETRY_FOR_SECONDS = 30.0
FIRST_RETRY_DELAY = 0.1
MAX_RETRY_DELAY = 2.0


@dataclass(frozen=True)
class Ack:
    event: str
    status: int | None  # the last answer; None when the last request itself failed
    at: float  # time.monotonic() when the last answer arrived
    attempts: int = 1

    @property
    def acknowledged(self) -> bool:
        return self.status is not None and 200 <= self.status < 300


def _retryable(status: int | None) -> bool:
    return status is None or status == 429 or status >= 500


def send_one(
    client: httpx.Client,
    url: str,
    secret: str,
    event: str,
    *,
    retry_for: float = RETRY_FOR_SECONDS,
) -> Ack:
    """Send one webhook and, while ingest does not accept it, send it again."""
    body = json.dumps({"id": event}).encode()
    give_up = time.monotonic() + retry_for
    delay = FIRST_RETRY_DELAY
    attempts = 0
    while True:
        attempts += 1
        headers = signing.headers(secret, event, int(time.time()), body)
        headers["content-type"] = "application/json"
        try:
            status: int | None = client.post(url, content=body, headers=headers).status_code
        except httpx.HTTPError:
            status = None
        if not _retryable(status) or time.monotonic() + delay > give_up:
            return Ack(event, status, time.monotonic(), attempts)
        time.sleep(delay)
        delay = min(delay * 2, MAX_RETRY_DELAY)


def send_events(
    url: str,
    secret: str,
    ids: Sequence[str],
    *,
    timeout: float = 5.0,
    retry_for: float = RETRY_FOR_SECONDS,
    rate: float | None = None,
) -> list[Ack]:
    acks: list[Ack] = []
    start = time.monotonic()
    with httpx.Client(timeout=timeout) as client:
        for i, event in enumerate(ids):
            if rate:
                time.sleep(max(0.0, start + i / rate - time.monotonic()))
            acks.append(send_one(client, url, secret, event, retry_for=retry_for))
    return acks
