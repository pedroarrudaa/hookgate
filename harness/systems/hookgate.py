"""hookgate under test: a fresh database per run, ``hookgate serve`` and ``hookgate worker``
processes, driven only through the command line, HTTP and SQL reads for diagnosis."""

from __future__ import annotations

import subprocess
import sys
from collections.abc import Sequence
from pathlib import Path

import psycopg

from harness.systems import Process
from harness.systems.base import ProcessSystem, repo_version, wait_for_port


class HookgateSystem(ProcessSystem):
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
        super().__init__(admin_url)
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

    def setup(
        self, receiver_url: str, log_dir: Path, *, database: tuple[str, int] | None = None
    ) -> None:
        self.create_database(log_dir, database)
        self._cli("migrate")
        self._cli("add-source", "harness", "--secret", self.source_secret)
        self._cli("add-destination", "harness", receiver_url)
        ingest = self._hookgate("ingest", "--log-level=WARNING", "serve", f"--port={self.port}")
        wait_for_port(self.port, ingest)

    def start_worker(self, name: str) -> Process:
        return self._hookgate(name, *self._worker_args)

    def diagnose(self, events: Sequence[str]) -> dict[str, str]:
        if not events:
            return {}
        with psycopg.connect(self.db_url) as conn:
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
            with psycopg.connect(self.db_url, connect_timeout=2) as conn:
                row = conn.execute(
                    "SELECT NOT EXISTS (SELECT 1 FROM deliveries WHERE state = 'pending')"
                ).fetchone()
        except psycopg.Error:
            return False
        return bool(row and row[0])

    def evidence(self) -> dict[str, int]:
        with psycopg.connect(self.db_url) as conn:
            row = conn.execute(
                "SELECT count(*) FILTER (WHERE NOT accepted), count(*) FROM delivery_attempts"
            ).fetchone()
        assert row is not None
        return {"attempts_recorded": int(row[1]), "results_fenced_out": int(row[0])}

    def versions(self) -> dict[str, str]:
        return {"hookgate": repo_version(), "postgresql": self.postgres_version()}

    def _cli(self, *args: str) -> None:
        subprocess.run(  # noqa: S603
            [self._bin, "--database-url", self.db_url, *args],
            check=True,
            capture_output=True,
        )

    def _hookgate(self, name: str, *args: str) -> Process:
        return self.spawn(name, [self._bin, "--database-url", self.process_db_url, *args])
