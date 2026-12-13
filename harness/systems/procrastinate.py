"""Procrastinate under test: its schema in a fresh database, the harness's ingest app for it
(``harness/apps/procrastinate``) under waitress, and ``procrastinate worker`` processes, all
in Procrastinate's own environment. The harness reads its tables only to diagnose."""

from __future__ import annotations

import os
import subprocess
from collections.abc import Sequence
from pathlib import Path

import psycopg

from harness import envs
from harness.systems import Process
from harness.systems.base import REPO_ROOT, ProcessSystem, repo_version, wait_for_port

SYSTEM = "procrastinate"
INBOX = "CREATE TABLE harness_inbox (webhook_id text PRIMARY KEY)"


class ProcrastinateSystem(ProcessSystem):
    name = SYSTEM

    def __init__(
        self,
        admin_url: str,
        *,
        connect_timeout: float = 1.0,
        read_timeout: float = 2.0,
        stalled_after: float = 8.0,
        heartbeat_every: float = 2.0,
        concurrency: int = 8,
    ) -> None:
        super().__init__(admin_url)
        # A killed worker's job is retried once its heartbeat is stalled_after old, by a check
        # that runs every second: up to stalled_after + heartbeat_every + 1 s.
        self.lease_seconds = stalled_after + heartbeat_every + 1.0
        self.settings = {
            "stalled_after_seconds": stalled_after,
            "heartbeat_every_seconds": heartbeat_every,
            "stalled_check_every_seconds": 1.0,
            "connect_timeout": connect_timeout,
            "read_timeout": read_timeout,
            "concurrency": concurrency,
            "max_attempts": 12,
        }
        self._concurrency = concurrency
        self._env = {
            "HARNESS_STALLED_AFTER": str(stalled_after),
            "HARNESS_HEARTBEAT_EVERY": str(heartbeat_every),
            "HARNESS_CONNECT_TIMEOUT": str(connect_timeout),
            "HARNESS_READ_TIMEOUT": str(read_timeout),
            "HARNESS_CONCURRENCY": str(concurrency),
            "SOURCE_SECRET": self.source_secret,
            "PYTHONPATH": os.pathsep.join([str(envs.app_dir(SYSTEM)), str(REPO_ROOT)]),
        }

    def setup(
        self, receiver_url: str, log_dir: Path, *, database: tuple[str, int] | None = None
    ) -> None:
        envs.prepare(SYSTEM)
        self.create_database(log_dir, database)
        self._env["RECEIVER_URL"] = receiver_url
        subprocess.run(  # noqa: S603
            [*self._procrastinate(), "schema", "--apply"],
            env={**os.environ, **self._env, "DATABASE_URL": self.db_url},
            cwd=envs.app_dir(SYSTEM),
            check=True,
            capture_output=True,
        )
        with psycopg.connect(self.db_url, autocommit=True) as conn:
            conn.execute(INBOX)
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
            env={**self._env, "DATABASE_URL": self.process_db_url},
            cwd=envs.app_dir(SYSTEM),
        )
        wait_for_port(self.port, ingest)

    def start_worker(self, name: str) -> Process:
        return self.spawn(
            name,
            [
                *self._procrastinate(),
                "worker",
                f"--name={name}",
                f"--concurrency={self._concurrency}",
            ],
            env={**self._env, "DATABASE_URL": self.process_db_url},
            cwd=envs.app_dir(SYSTEM),
        )

    def diagnose(self, events: Sequence[str]) -> dict[str, str]:
        if not events:
            return {}
        with psycopg.connect(self.db_url) as conn:
            rows = conn.execute(
                "SELECT i.webhook_id, j.status::text"
                " FROM harness_inbox i LEFT JOIN procrastinate_jobs j"
                "   ON j.task_name = 'deliver' AND j.args->>'event' = i.webhook_id"
                " WHERE i.webhook_id = ANY(%s)",
                (list(events),),
            ).fetchall()
        found = {r[0]: r[1] or "no job" for r in rows}
        return {e: found.get(e, "not stored") for e in events}

    def idle(self) -> bool:
        try:
            with psycopg.connect(self.db_url, connect_timeout=2) as conn:
                row = conn.execute(
                    "SELECT NOT EXISTS (SELECT 1 FROM procrastinate_jobs"
                    " WHERE task_name = 'deliver' AND status IN ('todo', 'doing'))"
                ).fetchone()
        except psycopg.Error:
            return False
        return bool(row and row[0])

    def evidence(self) -> dict[str, int]:
        with psycopg.connect(self.db_url) as conn:
            row = conn.execute(
                "SELECT count(*) FILTER (WHERE status = 'failed'),"
                " coalesce(sum(attempts), 0)"
                " FROM procrastinate_jobs WHERE task_name = 'deliver'"
            ).fetchone()
        assert row is not None
        return {"jobs_failed": int(row[0]), "job_attempts": int(row[1])}

    def versions(self) -> dict[str, str]:
        return {
            "harness": repo_version(),
            "procrastinate": envs.package_version(SYSTEM, "procrastinate"),
            "psycopg": envs.package_version(SYSTEM, "psycopg"),
            "postgresql": self.postgres_version(),
        }

    def _procrastinate(self) -> list[str]:
        return [str(envs.python(SYSTEM)), "-m", "procrastinate", "--app=tasks.app"]
