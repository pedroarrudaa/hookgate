"""DBOS under test: its system tables in a fresh database, the harness's ingest app for it
(``harness/apps/dbos``) under waitress, and worker processes that launch DBOS, all in DBOS's own
environment. The harness reads DBOS's tables only to diagnose."""

from __future__ import annotations

import os
import subprocess
from collections.abc import Sequence
from pathlib import Path

import psycopg

from harness import envs
from harness.systems import Process
from harness.systems.base import REPO_ROOT, ProcessSystem, as_url, repo_version, wait_for_port

SYSTEM = "dbos"
ACTIVE = ("ENQUEUED", "PENDING", "DELAYED")  # work not finished yet


class DBOSSystem(ProcessSystem):
    name = SYSTEM

    def __init__(
        self,
        admin_url: str,
        *,
        connect_timeout: float = 1.0,
        read_timeout: float = 2.0,
        recovery_budget: float = 8.0,
        poll_interval: float = 0.1,
        concurrency: int = 8,
    ) -> None:
        super().__init__(admin_url)
        # DBOS has no timeout after which another worker takes over a silent worker's
        # workflows: a worker recovers its own when it starts again under the same executor ID.
        # The budget only sets how long pause-worker lasts, the same as for hookgate.
        self.lease_seconds = recovery_budget
        self.settings = {
            "takeover_timeout_seconds": "none (recovery on restart, same executor ID)",
            "poll_interval": poll_interval,
            "connect_timeout": connect_timeout,
            "read_timeout": read_timeout,
            "concurrency": concurrency,
            "max_attempts": 12,
        }
        self._env = {
            "HARNESS_CONNECT_TIMEOUT": str(connect_timeout),
            "HARNESS_READ_TIMEOUT": str(read_timeout),
            "HARNESS_CONCURRENCY": str(concurrency),
            "HARNESS_POLL_INTERVAL": str(poll_interval),
            "SOURCE_SECRET": self.source_secret,
            "PYTHONPATH": os.pathsep.join([str(envs.app_dir(SYSTEM)), str(REPO_ROOT)]),
        }

    def setup(
        self, receiver_url: str, log_dir: Path, *, database: tuple[str, int] | None = None
    ) -> None:
        envs.prepare(SYSTEM)
        self.create_database(log_dir, database)
        self._env["RECEIVER_URL"] = receiver_url
        dbos = envs.python(SYSTEM).with_name("dbos")
        subprocess.run(  # noqa: S603
            [str(dbos), "migrate", "--sys-db-url", as_url(self.db_url)],
            cwd=envs.app_dir(SYSTEM),
            check=True,
            capture_output=True,
        )
        ingest = self.spawn(
            "ingest",
            [
                str(envs.python(SYSTEM)),
                "-m",
                "waitress",
                "--host=127.0.0.1",
                f"--port={self.port}",
                "--threads=8",
                "ingest:application",
            ],
            env={**self._env, "DATABASE_URL": as_url(self.process_db_url)},
            cwd=envs.app_dir(SYSTEM),
        )
        wait_for_port(self.port, ingest)

    def start_worker(self, name: str) -> Process:
        return self.spawn(
            name,
            [str(envs.python(SYSTEM)), "worker.py"],
            env={
                **self._env,
                "DATABASE_URL": as_url(self.process_db_url),
                "HARNESS_WORKER_NAME": name,
            },
            cwd=envs.app_dir(SYSTEM),
        )

    def diagnose(self, events: Sequence[str]) -> dict[str, str]:
        if not events:
            return {}
        with psycopg.connect(self.db_url) as conn:
            rows = conn.execute(
                "SELECT workflow_uuid, status FROM dbos.workflow_status"
                " WHERE workflow_uuid = ANY(%s)",
                (list(events),),
            ).fetchall()
        found = {r[0]: r[1] for r in rows}
        return {e: found.get(e, "not stored") for e in events}

    def idle(self) -> bool:
        try:
            with psycopg.connect(self.db_url, connect_timeout=2) as conn:
                row = conn.execute(
                    "SELECT NOT EXISTS (SELECT 1 FROM dbos.workflow_status"
                    " WHERE name = 'deliver' AND status = ANY(%s))",
                    (list(ACTIVE),),
                ).fetchone()
        except psycopg.Error:
            return False
        return bool(row and row[0])

    def evidence(self) -> dict[str, int]:
        with psycopg.connect(self.db_url) as conn:
            row = conn.execute(
                "SELECT count(*) FILTER (WHERE status NOT IN ('SUCCESS', 'ENQUEUED', 'PENDING',"
                " 'DELAYED')), coalesce(sum(greatest(recovery_attempts - 1, 0)), 0)"
                " FROM dbos.workflow_status WHERE name = 'deliver'"
            ).fetchone()
        assert row is not None
        return {"workflows_failed": int(row[0]), "workflows_dispatched_again": int(row[1])}

    def versions(self) -> dict[str, str]:
        return {
            "harness": repo_version(),
            "dbos": envs.package_version(SYSTEM, "dbos"),
            "psycopg": envs.package_version(SYSTEM, "psycopg"),
            "postgresql": self.postgres_version(),
        }
