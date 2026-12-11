"""hookgate under test: a fresh database per run, ``hookgate serve`` and ``hookgate worker``
processes, driven only through the command line, HTTP and SQL reads for diagnosis."""

from __future__ import annotations

import socket
import subprocess
import sys
import time
import uuid
from collections.abc import Sequence
from pathlib import Path
from typing import IO

import psycopg
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from harness import signing
from harness.systems import Process


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def wait_for_port(port: int, proc: Process, timeout: float = 15.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"the process meant to listen on {port} exited ({proc.returncode})")
        with socket.socket() as s:
            if s.connect_ex(("127.0.0.1", port)) == 0:
                return
        time.sleep(0.05)
    raise TimeoutError(f"nothing listening on port {port} after {timeout}s")


class HookgateSystem:
    name = "hookgate"

    def __init__(
        self,
        admin_url: str,
        *,
        connect_timeout: float = 1.0,
        read_timeout: float = 2.0,
        lease_seconds: float = 8.0,
        concurrency: int = 8,
        hookgate_bin: Path | None = None,
    ) -> None:
        self._admin_url = admin_url
        self.lease_seconds = lease_seconds
        self.settings = {
            "lease_seconds": lease_seconds,
            "connect_timeout": connect_timeout,
            "read_timeout": read_timeout,
            "concurrency": concurrency,
            "poll_interval": 0.1,
            "max_attempts": 12,
        }
        self._worker_args = [
            "worker",
            f"--concurrency={concurrency}",
            f"--lease-seconds={lease_seconds}",
            f"--connect-timeout={connect_timeout}",
            f"--read-timeout={read_timeout}",
            "--poll-interval=0.1",
        ]
        self._bin = str(hookgate_bin or Path(sys.executable).with_name("hookgate"))
        self._db_name = f"harness_{uuid.uuid4().hex[:12]}"
        self._db_url = make_conninfo(admin_url, dbname=self._db_name)
        self._process_db_url = self._db_url
        self._secret = signing.new_secret()
        self._port = free_port()
        self._processes: list[Process] = []
        self._workers_started = 0
        self._logs: list[IO[bytes]] = []
        self._log_dir = Path(".")
        self._created = False

    @property
    def ingest_url(self) -> str:
        return f"http://127.0.0.1:{self._port}/webhooks/harness"

    @property
    def source_secret(self) -> str:
        return self._secret

    @property
    def database_server(self) -> tuple[str, int]:
        params = conninfo_to_dict(self._admin_url)
        return (str(params.get("host") or "localhost"), int(params.get("port") or 5432))

    def setup(
        self, receiver_url: str, log_dir: Path, *, database: tuple[str, int] | None = None
    ) -> None:
        self._log_dir = log_dir
        if database is not None:
            host, port = database
            self._process_db_url = make_conninfo(self._db_url, host=host, port=str(port))
        with psycopg.connect(self._admin_url, autocommit=True) as admin:
            admin.execute(f'CREATE DATABASE "{self._db_name}"')
        self._created = True
        self._cli("migrate")
        self._cli("add-source", "harness", "--secret", self._secret)
        self._cli("add-destination", "harness", receiver_url)
        ingest = self._spawn("ingest", "--log-level=WARNING", "serve", f"--port={self._port}")
        wait_for_port(self._port, ingest)

    def start_worker(self) -> Process:
        self._workers_started += 1
        return self._spawn(f"worker-{self._workers_started}", *self._worker_args)

    def stop_worker(self, proc: Process) -> None:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=self.lease_seconds + 10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()

    def diagnose(self, events: Sequence[str]) -> dict[str, str]:
        if not events:
            return {}
        with psycopg.connect(self._db_url) as conn:
            rows = conn.execute(
                "SELECT e.external_id, d.state::text AS state"
                " FROM events e LEFT JOIN deliveries d ON d.event_id = e.id"
                " WHERE e.external_id = ANY(%s)",
                (list(events),),
            ).fetchall()
        found = {r[0]: r[1] or "no delivery row" for r in rows}
        return {e: found.get(e, "not stored") for e in events}

    def idle(self) -> bool:
        try:
            with psycopg.connect(self._db_url, connect_timeout=2) as conn:
                row = conn.execute(
                    "SELECT NOT EXISTS (SELECT 1 FROM deliveries WHERE state = 'pending')"
                ).fetchone()
        except psycopg.Error:
            return False
        return bool(row and row[0])

    def evidence(self) -> dict[str, int]:
        with psycopg.connect(self._db_url) as conn:
            row = conn.execute(
                "SELECT count(*) FILTER (WHERE NOT accepted), count(*) FROM delivery_attempts"
            ).fetchone()
        assert row is not None
        return {"attempts_recorded": int(row[1]), "results_fenced_out": int(row[0])}

    def versions(self) -> dict[str, str]:
        hookgate = subprocess.run(
            ["git", "describe", "--always", "--dirty"],  # noqa: S607
            capture_output=True,
            text=True,
            check=False,
            cwd=Path(__file__).resolve().parents[2],
        ).stdout.strip()
        with psycopg.connect(self._admin_url) as conn:
            row = conn.execute("SHOW server_version").fetchone()
        return {"hookgate": hookgate or "unknown", "postgresql": str(row[0] if row else "?")}

    def teardown(self) -> None:
        for proc in self._processes:
            if proc.poll() is None:
                proc.kill()
                proc.wait()
        for log in self._logs:
            log.close()
        if self._created:
            with psycopg.connect(self._admin_url, autocommit=True) as admin:
                admin.execute(f'DROP DATABASE IF EXISTS "{self._db_name}" WITH (FORCE)')
            self._created = False

    def _cli(self, *args: str) -> None:
        subprocess.run(  # noqa: S603
            [self._bin, "--database-url", self._db_url, *args],
            check=True,
            capture_output=True,
        )

    def _spawn(self, name: str, *args: str) -> Process:
        log = (self._log_dir / f"{name}.log").open("wb")
        self._logs.append(log)
        proc = subprocess.Popen(  # noqa: S603
            [self._bin, "--database-url", self._process_db_url, *args], stdout=log, stderr=log
        )
        self._processes.append(proc)
        return proc
