"""The HTTP endpoint that accepts webhooks: verify, store once, acknowledge.

    POST /webhooks/<source_id>

The sender gets a 2xx only after the event and its deliveries are committed (ADR-0001). A 2xx
is the moment the sender stops retrying, so anything that goes wrong before the commit must
answer with a status that makes it retry.

=====  ===========================================================  ======================
Code   Meaning                                                      Sender should
=====  ===========================================================  ======================
202    Stored. Body: ``{"event_id": n, "duplicate": false}``        stop
200    Already stored under this webhook-id (``"duplicate": true``)  stop
400    Content-Length is not a number, or the body was cut short    fix the request
401    Signature, timestamp or webhook-id is not valid              fix its secret or clock
404    No such source, or another path                              fix the URL
405    A method other than POST                                     fix the request
411    No Content-Length                                            send one
413    Body larger than ``max_body_bytes``                          send less
503    Storage unavailable                                          retry
=====  ===========================================================  ======================

This is a plain WSGI application (ADR-0002); ``hookgate serve`` runs it under waitress.
"""

from __future__ import annotations

import json
import logging
import re
import time
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from typing import Any, Protocol

import psycopg

from hookgate import signing, store
from hookgate.db import Conn

log = logging.getLogger(__name__)

DEFAULT_MAX_BODY_BYTES = 1024 * 1024
_PATH = re.compile(r"^/webhooks/([a-z0-9][a-z0-9_-]{0,62})/?$")  # same rule as sources.id

StartResponse = Callable[[str, list[tuple[str, str]]], Any]

_REASONS = {
    200: "OK",
    202: "Accepted",
    400: "Bad Request",
    401: "Unauthorized",
    404: "Not Found",
    405: "Method Not Allowed",
    411: "Length Required",
    413: "Content Too Large",
    500: "Internal Server Error",
    503: "Service Unavailable",
}


class Connections(Protocol):
    def get(self) -> Conn: ...
    def discard(self) -> None: ...


@dataclass(frozen=True)
class _Response:
    status: int
    body: dict[str, object]
    headers: tuple[tuple[str, str], ...] = ()


class IngestApp:
    def __init__(
        self,
        connections: Connections,
        *,
        max_body_bytes: int = DEFAULT_MAX_BODY_BYTES,
        clock: Callable[[], float] = time.time,
    ) -> None:
        if max_body_bytes < 1:
            raise ValueError("max_body_bytes must be >= 1")
        self._connections = connections
        self._max_body_bytes = max_body_bytes
        self._clock = clock

    def __call__(self, environ: dict[str, Any], start_response: StartResponse) -> Iterable[bytes]:
        try:
            response = self._handle(environ)
        except Exception:
            log.exception("unexpected error while ingesting")
            response = _Response(500, {"error": "internal error"})
        body = json.dumps(response.body).encode()
        start_response(
            f"{response.status} {_REASONS[response.status]}",
            [
                ("Content-Type", "application/json"),
                ("Content-Length", str(len(body))),
                *response.headers,
            ],
        )
        return [body]

    def _handle(self, environ: dict[str, Any]) -> _Response:
        match = _PATH.match(environ.get("PATH_INFO", ""))
        if match is None:
            return _Response(404, {"error": "not found"})
        if environ.get("REQUEST_METHOD") != "POST":
            return _Response(405, {"error": "method not allowed"}, (("Allow", "POST"),))
        source_id = match.group(1)

        raw_length = environ.get("CONTENT_LENGTH") or ""
        if not raw_length:
            return _Response(411, {"error": "Content-Length required"})
        if not raw_length.isascii() or not raw_length.isdigit():
            return _Response(400, {"error": "invalid Content-Length"})
        length = int(raw_length)
        if length > self._max_body_bytes:
            # Refuse before reading: a sender cannot make hookgate buffer an oversized body.
            return _Response(413, {"error": f"body larger than {self._max_body_bytes} bytes"})
        body = environ["wsgi.input"].read(length)
        if len(body) != length:
            return _Response(400, {"error": "body shorter than Content-Length"})

        headers = {
            "webhook-id": environ.get("HTTP_WEBHOOK_ID", ""),
            "webhook-timestamp": environ.get("HTTP_WEBHOOK_TIMESTAMP", ""),
            "webhook-signature": environ.get("HTTP_WEBHOOK_SIGNATURE", ""),
        }
        content_type = environ.get("CONTENT_TYPE") or "application/json"

        try:
            return self._verify_and_store(source_id, headers, body, content_type)
        except psycopg.Error:
            # Usually nothing was committed. If the connection broke right after the COMMIT,
            # the event is stored and the 503 is too pessimistic, which is safe: the sender
            # retries with the same webhook-id and gets 200 as a duplicate.
            log.exception("storage error while ingesting into source %s", source_id)
            self._connections.discard()
            return _Response(503, {"error": "storage unavailable"}, (("Retry-After", "5"),))

    def _verify_and_store(
        self, source_id: str, headers: dict[str, str], body: bytes, content_type: str
    ) -> _Response:
        conn = self._connections.get()
        secrets = store.source_secrets(conn, source_id)
        if secrets is None:
            return _Response(404, {"error": "unknown source"})
        keys = [signing.decode_secret(s) for s in secrets]
        try:
            webhook_id = signing.verify(keys, headers, body, now=int(self._clock()))
        except signing.VerificationError as exc:
            log.info("rejected webhook for source %s: %s", source_id, exc.reason)
            return _Response(401, {"error": exc.reason})

        result = store.ingest(
            conn,
            source_id=source_id,
            external_id=webhook_id,
            payload=body,
            content_type=content_type,
        )
        return _Response(
            200 if result.duplicate else 202,
            {"event_id": result.event_id, "duplicate": result.duplicate},
        )
