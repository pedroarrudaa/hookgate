"""Plumbing shared by the adapters: a fresh database per run, processes with their own logs,
signals sent to whole process groups, and a clean teardown.

Every process starts in its own session, so a signal reaches the process and any children it
spawned (some workers run a helper process next to the main one).
"""

from __future__ import annotations

import contextlib
import os
import signal
import socket
import subprocess
import time
import uuid
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import IO
from urllib.parse import quote

import psycopg
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from harness import signing
from harness.systems import Process

REPO_ROOT = Path(__file__).resolve().parents[2]


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def wait_for_port(port: int, proc: Process, timeout: float = 30.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"the process meant to listen on {port} exited ({proc.returncode})")
        with socket.socket() as s:
            if s.connect_ex(("127.0.0.1", port)) == 0:
                return
        time.sleep(0.05)
    raise TimeoutError(f"nothing listening on port {port} after {timeout}s")


def as_url(conninfo: str) -> str:
    """The same connection as a ``postgresql://`` URL, for libraries built on SQLAlchemy."""
    params = conninfo_to_dict(conninfo)
    auth = quote(str(params.get("user") or ""), safe="")
    if params.get("password"):
        auth += ":" + quote(str(params["password"]), safe="")
    host = params.get("host") or "localhost"
    port = params.get("port") or 5432
    return f"postgresql://{auth}@{host}:{port}/{quote(str(params['dbname']), safe='')}"


def repo_version() -> str:
    """The commit of this repository, which holds the harness and each system's app code."""
    described = subprocess.run(
        ["git", "describe", "--always", "--dirty"],  # noqa: S607
        capture_output=True,
        text=True,
        check=False,
        cwd=REPO_ROOT,
    ).stdout.strip()
    return described or "unknown"


def signal_group(proc: Process, sig: signal.Signals) -> None:
    """Send ``sig`` to the process and everything in its process group."""
    if proc.poll() is None:
        # EPERM: macOS's answer when the group is left with only an exited, unreaped leader.
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.killpg(proc.pid, sig)


class ProcessSystem:
    """A system run as processes against a database created for the run and dropped after."""

    name = "base"
    lease_seconds = 0.0
    settings: dict[str, float | str]

    def __init__(self, admin_url: str) -> None:
        self._admin_url = admin_url
        self._db_name = f"harness_{uuid.uuid4().hex[:12]}"
        self.db_url = make_conninfo(admin_url, dbname=self._db_name)
        self.process_db_url = self.db_url
        self._secret = signing.new_secret()
        self.port = free_port()
        self._processes: list[Process] = []
        self._logs: list[IO[bytes]] = []
        self.log_dir = Path(".")
        self._created = False

    @property
    def ingest_url(self) -> str:
        return f"http://127.0.0.1:{self.port}/webhooks/harness"

    @property
    def source_secret(self) -> str:
        return self._secret

    @property
    def database_server(self) -> tuple[str, int]:
        params = conninfo_to_dict(self._admin_url)
        return (str(params.get("host") or "localhost"), int(params.get("port") or 5432))

    def create_database(self, log_dir: Path, database: tuple[str, int] | None) -> None:
        self.log_dir = log_dir
        if database is not None:
            host, port = database
            self.process_db_url = make_conninfo(self.db_url, host=host, port=str(port))
        with psycopg.connect(self._admin_url, autocommit=True) as admin:
            admin.execute(f'CREATE DATABASE "{self._db_name}"')
        self._created = True

    def stop_worker(self, proc: Process) -> None:
        signal_group(proc, signal.SIGTERM)
        try:
            proc.wait(timeout=self.lease_seconds + 10)
        except subprocess.TimeoutExpired:
            signal_group(proc, signal.SIGKILL)
            proc.wait()

    def postgres_version(self) -> str:
        with psycopg.connect(self._admin_url) as conn:
            row = conn.execute("SHOW server_version").fetchone()
        return str(row[0] if row else "?")

    def teardown(self) -> None:
        for proc in self._processes:
            signal_group(proc, signal.SIGKILL)
            proc.wait()
        for log in self._logs:
            log.close()
        if self._created:
            with psycopg.connect(self._admin_url, autocommit=True) as admin:
                admin.execute(f'DROP DATABASE IF EXISTS "{self._db_name}" WITH (FORCE)')
            self._created = False

    def spawn(
        self,
        name: str,
        argv: Sequence[str],
        *,
        env: Mapping[str, str] | None = None,
        cwd: Path | None = None,
    ) -> Process:
        """Start a process in its own session, appending its output to ``<name>.log`` (a
        restarted worker keeps writing to the same file)."""
        log = (self.log_dir / f"{name}.log").open("ab")
        self._logs.append(log)
        proc = subprocess.Popen(  # noqa: S603
            list(argv),
            stdout=log,
            stderr=log,
            env={**os.environ, **env} if env else None,
            cwd=cwd,
            start_new_session=True,
        )
        self._processes.append(proc)
        return proc
