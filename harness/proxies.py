"""Two small TCP proxies that inject network faults the harness cannot cause with signals.

* ``TcpProxy`` sits between a system's workers and the receiver. ``partition()`` makes it drop
  every byte in both directions, so requests stall and responses vanish; ``heal()`` resets the
  connections that lived through the partition and lets new ones through. A request that
  reached the receiver before the partition still happened; only its answer is lost.
* ``PostgresProxy`` sits between a system's processes and PostgreSQL and reads the server's
  side of the wire protocol. Once ``arm()``-ed, every connection open at that moment is closed
  right after the server confirms its next commit, before the confirmation is passed on: the
  transaction is durable, and the client cannot know it. A commit is either an explicit
  ``COMMIT`` or, for a client in autocommit mode, a statement PostgreSQL ran in a transaction of
  its own: the server has committed it once it reports itself idle again without an error.

Both listen on 127.0.0.1 on a free port and forward to one upstream address.
"""

from __future__ import annotations

import contextlib
import socket
import struct
import threading

SSL_REQUEST = 80877103
GSSENC_REQUEST = 80877104
# Statements that open or abandon a transaction rather than commit one.
NOT_COMMITS = (b"BEGIN\x00", b"START TRANSACTION\x00", b"ROLLBACK\x00")


def _shut(*socks: socket.socket) -> None:
    for s in socks:
        with contextlib.suppress(OSError):
            s.shutdown(socket.SHUT_RDWR)
        s.close()


class _Proxy:
    def __init__(self, upstream: tuple[str, int]) -> None:
        self.upstream = upstream
        self._lock = threading.Lock()
        self._listener = socket.create_server(("127.0.0.1", 0))
        self._closed = False
        self._open: set[tuple[socket.socket, socket.socket]] = set()
        threading.Thread(target=self._accept, daemon=True).start()

    @property
    def address(self) -> tuple[str, int]:
        return ("127.0.0.1", int(self._listener.getsockname()[1]))

    def close(self) -> None:
        self._closed = True
        _shut(self._listener)
        with self._lock:
            pairs, self._open = list(self._open), set()
        for pair in pairs:
            _shut(*pair)

    def _accept(self) -> None:
        while not self._closed:
            try:
                client, _ = self._listener.accept()
            except OSError:
                return
            try:
                server = socket.create_connection(self.upstream, timeout=5)
                server.settimeout(None)
            except OSError:
                _shut(client)
                continue
            pair = (client, server)
            with self._lock:
                self._open.add(pair)
            self._serve(pair)

    def _forget(self, pair: tuple[socket.socket, socket.socket]) -> None:
        with self._lock:
            self._open.discard(pair)
        _shut(*pair)

    def _serve(self, pair: tuple[socket.socket, socket.socket]) -> None:
        raise NotImplementedError


class TcpProxy(_Proxy):
    def __init__(self, upstream: tuple[str, int]) -> None:
        self._partitioned = threading.Event()
        self._tainted: set[tuple[socket.socket, socket.socket]] = set()
        super().__init__(upstream)

    def partition(self) -> None:
        with self._lock:
            self._partitioned.set()
            self._tainted |= self._open

    def heal(self) -> None:
        with self._lock:
            self._partitioned.clear()
            tainted, self._tainted = self._tainted, set()
        for pair in tainted:
            self._forget(pair)

    def _serve(self, pair: tuple[socket.socket, socket.socket]) -> None:
        with self._lock:
            if self._partitioned.is_set():
                self._tainted.add(pair)
        client, server = pair
        for src, dst in ((client, server), (server, client)):
            threading.Thread(target=self._pump, args=(pair, src, dst), daemon=True).start()

    def _pump(
        self, pair: tuple[socket.socket, socket.socket], src: socket.socket, dst: socket.socket
    ) -> None:
        try:
            while data := src.recv(65536):
                if not self._partitioned.is_set():
                    dst.sendall(data)
        except OSError:
            pass
        self._forget(pair)


class PostgresProxy(_Proxy):
    def __init__(self, upstream: tuple[str, int]) -> None:
        self._armed: set[socket.socket] = set()  # client sockets to cut at their next commit
        self.commits_cut = 0
        super().__init__(upstream)

    def arm(self) -> None:
        with self._lock:
            self._armed = {client for client, _ in self._open}

    def _serve(self, pair: tuple[socket.socket, socket.socket]) -> None:
        threading.Thread(target=self._client_side, args=(pair,), daemon=True).start()

    def _client_side(self, pair: tuple[socket.socket, socket.socket]) -> None:
        client, server = pair
        try:
            # The startup phase: messages without a type byte. Refuse encryption so the rest of
            # the conversation stays readable; libpq then carries on in plain text.
            while True:
                head = _recv_exactly(client, 8)
                length, code = struct.unpack("!II", head)
                if code in (SSL_REQUEST, GSSENC_REQUEST):
                    client.sendall(b"N")
                    continue
                server.sendall(head + _recv_exactly(client, length - 8))
                break
            threading.Thread(target=self._server_side, args=(pair,), daemon=True).start()
            while data := client.recv(65536):
                server.sendall(data)
        except OSError:
            pass
        self._forget(pair)

    def _server_side(self, pair: tuple[socket.socket, socket.socket]) -> None:
        client, server = pair
        status = b"I"  # the transaction status in the server's last ReadyForQuery
        # An armed connection's statement that may have committed on its own: its end is held
        # back until ReadyForQuery tells whether it committed.
        held: list[bytes] = []
        try:
            while True:
                head = _recv_exactly(server, 5)
                kind, length = head[:1], struct.unpack("!I", head[1:])[0]
                message = head + _recv_exactly(server, length - 4)
                body = message[5:]
                if held:
                    held.append(message)
                    if kind == b"Z":
                        status = body[:1]
                        if status == b"I" and self._take(client):
                            break
                    if kind in (b"E", b"Z"):  # failed, or still inside a transaction
                        client.sendall(b"".join(held))
                        held = []
                    continue
                if kind == b"C" and body == b"COMMIT\x00":
                    if self._take(client):
                        break
                elif kind == b"C" and status == b"I" and body not in NOT_COMMITS:
                    if self._armed_now(client):
                        held.append(message)
                        continue
                elif kind == b"Z":
                    status = body[:1]
                client.sendall(message)
        except OSError:
            pass
        self._forget(pair)

    def _armed_now(self, client: socket.socket) -> bool:
        with self._lock:
            return client in self._armed

    def _take(self, client: socket.socket) -> bool:
        """Whether to cut this connection now; each armed connection is cut once."""
        with self._lock:
            cut = client in self._armed
            self._armed.discard(client)
            if cut:
                self.commits_cut += 1
        return cut


def _recv_exactly(sock: socket.socket, n: int) -> bytes:
    chunks = []
    while n:
        chunk = sock.recv(n)
        if not chunk:
            raise ConnectionResetError("peer closed")
        chunks.append(chunk)
        n -= len(chunk)
    return b"".join(chunks)
