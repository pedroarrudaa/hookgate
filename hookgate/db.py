"""Connections and schema migrations."""

from __future__ import annotations

import threading
from importlib import resources

import psycopg
from psycopg.rows import DictRow, dict_row

Conn = psycopg.Connection[DictRow]

# Arbitrary constant: every hookgate process that migrates takes this advisory lock first, so
# two processes starting together apply each migration once instead of racing.
_MIGRATION_LOCK = 0x686F6F6B  # "hook"


def connect(url: str) -> Conn:
    """Autocommit connection: every unit of work opens its own ``conn.transaction()``."""
    return psycopg.connect(url, autocommit=True, row_factory=dict_row)


class ThreadConnections:
    """One connection per thread, opened on first use and replaced once it breaks.

    A psycopg connection runs one transaction at a time. Giving every server thread its own
    keeps requests from waiting on each other without a pool and its locking.
    """

    def __init__(self, url: str) -> None:
        self._url = url
        self._local = threading.local()
        self._lock = threading.Lock()
        self._opened: list[Conn] = []

    def get(self) -> Conn:
        conn: Conn | None = getattr(self._local, "conn", None)
        if conn is None or conn.closed or conn.broken:
            conn = connect(self._url)
            self._local.conn = conn
            with self._lock:
                self._opened.append(conn)
        return conn

    def discard(self) -> None:
        """Drop this thread's connection after an error; the next ``get`` opens a fresh one."""
        conn: Conn | None = getattr(self._local, "conn", None)
        self._local.conn = None
        if conn is not None:
            conn.close()

    def close_all(self) -> None:
        with self._lock:
            for conn in self._opened:
                conn.close()
            self._opened.clear()


def migrate(conn: Conn) -> list[str]:
    """Apply pending migrations in file-name order and return the versions applied."""
    files = sorted(
        (f for f in resources.files("hookgate.migrations").iterdir() if f.name.endswith(".sql")),
        key=lambda f: f.name,
    )
    applied_now: list[str] = []
    with conn.transaction():
        conn.execute("SELECT pg_advisory_xact_lock(%s)", (_MIGRATION_LOCK,))
        conn.execute(
            "CREATE TABLE IF NOT EXISTS schema_migrations ("
            " version text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())"
        )
        done = {r["version"] for r in conn.execute("SELECT version FROM schema_migrations")}
        for f in files:
            version = f.name.removesuffix(".sql")
            if version in done:
                continue
            # A file holds several statements; without parameters psycopg sends it as one
            # simple query, and the surrounding transaction makes the migration all-or-nothing.
            conn.execute(f.read_bytes())
            conn.execute("INSERT INTO schema_migrations (version) VALUES (%s)", (version,))
            applied_now.append(version)
    return applied_now
