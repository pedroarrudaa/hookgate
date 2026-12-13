"""The receiver at the end of the line: it counts every request that reaches it.

Each request is a side effect the system under test caused, so every request is recorded
before it is answered. A request the system never sees answered still happened. A request cut
off before its whole body arrived (the sender was killed while writing it) could not have had
an effect at a real receiver, which would reject it; it is counted apart, as cut off.

The receiver can also *hold* requests: from the ``hold_at``-th request on, it records each one
and then waits before answering, until the harness calls ``release``. That keeps requests in
flight at a known moment, which is when the harness injects its fault.

A warm-up webhook (its id starts with ``warmup-``) is recorded apart and never held: it only
shows that the system is ready before the measured workload starts.

With ``keep_alive``, the receiver speaks HTTP/1.1 and keeps connections open between requests,
as most real receivers do, and accepts a longer queue of new connections. The throughput
measurement uses it; the fault runs keep the receiver they were measured with, which closes
each connection after its answer.
"""

from __future__ import annotations

import json
import threading
import time
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

WARMUP_PREFIX = "warmup-"


class _KeepAliveServer(ThreadingHTTPServer):
    request_queue_size = 128  # the listen backlog: 64 workers' connections arrive at once


def url_for(address: tuple[str, int]) -> str:
    return f"http://{address[0]}:{address[1]}/hook"


@dataclass(frozen=True)
class Reception:
    event: str  # the workload's id, read from the body
    at: float  # time.monotonic() when the request arrived


class CountingReceiver:
    def __init__(
        self, *, hold_at: int | None = None, hold_timeout: float = 120.0, keep_alive: bool = False
    ) -> None:
        self.receptions: list[Reception] = []
        self.warmups: list[Reception] = []
        self.cut_off = 0
        self.triggered = threading.Event()
        self._release = threading.Event()
        if hold_at is None:
            self._release.set()
        self._hold_at = hold_at
        self._hold_timeout = hold_timeout
        self._lock = threading.Lock()
        receiver = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length") or 0)
                body = self.rfile.read(length)
                if len(body) < length:
                    receiver._record_cut_off()
                    self.close_connection = True
                    return
                receiver._record(body)
                try:
                    self.send_response(200)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                except OSError:
                    pass  # the sender died or gave up; the request still counted

            def log_message(self, format: str, *args: Any) -> None:
                pass

        if keep_alive:
            Handler.protocol_version = "HTTP/1.1"
        self._server = (_KeepAliveServer if keep_alive else ThreadingHTTPServer)(
            ("127.0.0.1", 0), Handler
        )
        self._server.daemon_threads = True
        self._thread = threading.Thread(
            target=self._server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
        )

    @property
    def address(self) -> tuple[str, int]:
        return ("127.0.0.1", int(self._server.server_address[1]))

    @property
    def url(self) -> str:
        return url_for(self.address)

    def start(self) -> CountingReceiver:
        self._thread.start()
        return self

    def release(self) -> None:
        self._release.set()

    def close(self) -> None:
        self._release.set()
        self._server.shutdown()
        self._server.server_close()

    def wait_for_warmup(self, event: str, timeout: float) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            with self._lock:
                if any(r.event == event for r in self.warmups):
                    return True
            time.sleep(0.01)
        return False

    def snapshot(self) -> list[Reception]:
        with self._lock:
            return list(self.receptions)

    def _record_cut_off(self) -> None:
        with self._lock:
            self.cut_off += 1

    def _record(self, body: bytes) -> None:
        try:
            event = str(json.loads(body)["id"])
        except (ValueError, KeyError, TypeError):
            event = "?"
        with self._lock:
            if event.startswith(WARMUP_PREFIX):
                self.warmups.append(Reception(event, time.monotonic()))
                return
            self.receptions.append(Reception(event, time.monotonic()))
            count = len(self.receptions)
        if self._hold_at is not None and count >= self._hold_at:
            self.triggered.set()
            self._release.wait(self._hold_timeout)
