"""Absurd under test: the schema of the same release in a fresh database, the harness's ingest
app for it (``harness/apps/absurd``) under waitress, and worker processes, all in Absurd's own
environment. The harness reads Absurd's tables only to diagnose."""

from __future__ import annotations

import hashlib
import os
import urllib.request
from collections.abc import Sequence
from pathlib import Path

import psycopg

from harness import envs
from harness.systems import Process
from harness.systems.base import REPO_ROOT, ProcessSystem, repo_version, wait_for_port

SYSTEM = "absurd"
RELEASE = "0.5.1"
# The schema is not in the Python package; absurdctl downloads it from the repository. The
# harness fetches the file of the release it measures and checks it has not changed.
SCHEMA_URL = f"https://raw.githubusercontent.com/earendil-works/absurd/{RELEASE}/sql/absurd.sql"
SCHEMA_SHA256 = "9119e6ae8cee54e3aca5d98bb3279bded79e44cc82d02fdff83bbc95d6c7d0dc"
QUEUE = "deliveries"  # its tables are absurd.t_deliveries (tasks) and absurd.r_deliveries (runs)
ACTIVE = ("pending", "sleeping", "running")


def schema_sql() -> str:
    cached = envs.app_dir(SYSTEM) / ".venv" / f"absurd-{RELEASE}.sql"
    if not cached.exists():
        with urllib.request.urlopen(SCHEMA_URL, timeout=60) as response:
            data = response.read()
        digest = hashlib.sha256(data).hexdigest()
        if digest != SCHEMA_SHA256:
            raise RuntimeError(f"{SCHEMA_URL} has sha256 {digest}, expected {SCHEMA_SHA256}")
        cached.write_bytes(data)
    return cached.read_text()


class AbsurdSystem(ProcessSystem):
    name = SYSTEM

    def __init__(
        self,
        admin_url: str,
        *,
        connect_timeout: float = 1.0,
        read_timeout: float = 2.0,
        claim_timeout: int = 8,
        poll_interval: float = 0.1,
        concurrency: int = 8,
    ) -> None:
        super().__init__(admin_url)
        # A silent worker's claim expires after claim_timeout; the next worker to look for work
        # fails the run, and the next attempt waits the retry strategy's first delay, 1 s.
        self.lease_seconds = claim_timeout + 1.0
        self.settings = {
            "claim_timeout_seconds": claim_timeout,
            "first_retry_delay_seconds": 1.0,
            "poll_interval": poll_interval,
            "connect_timeout": connect_timeout,
            "read_timeout": read_timeout,
            "concurrency": concurrency,
            "max_attempts": 12,
        }
        self._env = {
            "HARNESS_CONNECT_TIMEOUT": str(connect_timeout),
            "HARNESS_READ_TIMEOUT": str(read_timeout),
            "HARNESS_CLAIM_TIMEOUT": str(claim_timeout),
            "HARNESS_CONCURRENCY": str(concurrency),
            "HARNESS_POLL_INTERVAL": str(poll_interval),
            "SOURCE_SECRET": self.source_secret,
            "PYTHONPATH": os.pathsep.join([str(envs.app_dir(SYSTEM)), str(REPO_ROOT)]),
        }

    def setup(
        self, receiver_url: str, log_dir: Path, *, database: tuple[str, int] | None = None
    ) -> None:
        envs.prepare(SYSTEM)
        sql = schema_sql()
        self.create_database(log_dir, database)
        self._env["RECEIVER_URL"] = receiver_url
        with psycopg.connect(self.db_url, autocommit=True) as conn:
            conn.execute(sql.encode())
            conn.execute("SELECT absurd.create_queue(%s)", (QUEUE,))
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
            [str(envs.python(SYSTEM)), "worker.py"],
            env={**self._env, "DATABASE_URL": self.process_db_url, "HARNESS_WORKER_NAME": name},
            cwd=envs.app_dir(SYSTEM),
        )

    def diagnose(self, events: Sequence[str]) -> dict[str, str]:
        if not events:
            return {}
        with psycopg.connect(self.db_url) as conn:
            rows = conn.execute(
                "SELECT idempotency_key, state FROM absurd.t_deliveries"
                " WHERE idempotency_key = ANY(%s)",
                (list(events),),
            ).fetchall()
        found = {r[0]: r[1] for r in rows}
        return {e: found.get(e, "not stored") for e in events}

    def idle(self) -> bool:
        try:
            with psycopg.connect(self.db_url, connect_timeout=2) as conn:
                row = conn.execute(
                    "SELECT NOT EXISTS (SELECT 1 FROM absurd.t_deliveries WHERE state = ANY(%s))",
                    (list(ACTIVE),),
                ).fetchone()
        except psycopg.Error:
            return False
        return bool(row and row[0])

    def evidence(self) -> dict[str, int]:
        with psycopg.connect(self.db_url) as conn:
            row = conn.execute(
                "SELECT (SELECT count(*) FROM absurd.t_deliveries WHERE state = 'failed'),"
                " (SELECT count(*) FROM absurd.r_deliveries),"
                " (SELECT count(*) FROM absurd.r_deliveries"
                "   WHERE failure_reason->>'name' = '$ClaimTimeout')"
            ).fetchone()
        assert row is not None
        return {
            "tasks_failed": int(row[0]),
            "runs": int(row[1]),
            "claims_expired": int(row[2]),
        }

    def versions(self) -> dict[str, str]:
        return {
            "harness": repo_version(),
            "absurd-sdk": envs.package_version(SYSTEM, "absurd-sdk"),
            "absurd-schema": RELEASE,
            "psycopg": envs.package_version(SYSTEM, "psycopg"),
            "postgresql": self.postgres_version(),
        }
