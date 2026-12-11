"""The sender: signed webhooks to the system's ingest, and a record of which were acknowledged.

An acknowledgement (a 2xx) is the system's promise to deliver. Only acknowledged events count
when the harness looks for lost work; a sender that got no 2xx would retry, so a missing
delivery of an unacknowledged event is not the system's fault.
"""

from __future__ import annotations

import json
import time
from collections.abc import Sequence
from dataclasses import dataclass

import httpx

from harness import signing


@dataclass(frozen=True)
class Ack:
    event: str
    status: int | None  # None when the request itself failed
    at: float  # time.monotonic() when the answer arrived

    @property
    def acknowledged(self) -> bool:
        return self.status is not None and 200 <= self.status < 300


def send_events(url: str, secret: str, ids: Sequence[str], *, timeout: float = 5.0) -> list[Ack]:
    acks: list[Ack] = []
    with httpx.Client(timeout=timeout) as client:
        for event in ids:
            body = json.dumps({"id": event}).encode()
            headers = signing.headers(secret, event, int(time.time()), body)
            headers["content-type"] = "application/json"
            try:
                status: int | None = client.post(url, content=body, headers=headers).status_code
            except httpx.HTTPError:
                status = None
            acks.append(Ack(event, status, time.monotonic()))
    return acks
