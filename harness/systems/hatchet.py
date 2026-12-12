"""Hatchet under test: the hatchet-lite engine of a pinned release in a container, on a fresh
database with PostgreSQL as its message queue, the harness's ingest app for it
(``harness/apps/hatchet``) under waitress, and worker processes in Hatchet's own environment.
The harness reads the engine's tables only to diagnose.

The engine is a service between the system's processes and PostgreSQL: ingest and workers talk
to it over gRPC, and only the engine holds database connections. Faults that cut or stop the
database therefore reach Hatchet through its engine.
"""

from __future__ import annotations

import os
import subprocess
import time
import urllib.error
import urllib.request
from collections.abc import Sequence
from pathlib import Path

import psycopg
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from harness import envs
from harness.systems import Process
from harness.systems.base import (
    REPO_ROOT,
    ProcessSystem,
    as_url,
    free_port,
    repo_version,
    wait_for_port,
)

SYSTEM = "hatchet"
ENGINE = "v0.124.3"
IMAGE = f"ghcr.io/hatchet-dev/hatchet/hatchet-lite:{ENGINE}"
TENANT = "707d0855-80ab-4e1f-a156-f1c4546cbf52"  # the tenant the engine seeds on first start
KEY_PREFIX = "deliver:"  # see harness/apps/hatchet/deliver.py
ENGINE_READY_SECONDS = 120.0
# The engine's controllers look for timed-out attempts about every second while busy.
TIMEOUT_CHECK_SECONDS = 1.0
FIRST_RETRY_DELAY_SECONDS = 2.0


def _from_container(conninfo: str) -> str:
    """The same database as seen from inside a container: the host's loopback is
    host.docker.internal there."""
    host = str(conninfo_to_dict(conninfo).get("host") or "localhost")
    if host in ("localhost", "127.0.0.1", "::1"):
        conninfo = make_conninfo(conninfo, host="host.docker.internal")
    return as_url(conninfo) + "?sslmode=disable"


class HatchetSystem(ProcessSystem):
    name = SYSTEM

    def __init__(
        self,
        admin_url: str,
        *,
        connect_timeout: float = 1.0,
        read_timeout: float = 2.0,
        execution_timeout: int = 8,
        slots: int = 8,
    ) -> None:
        super().__init__(admin_url)
        # A silent worker's attempt is failed once its execution timeout passes and the engine's
        # next check sees it; the retry waits the backoff's first delay.
        self.lease_seconds = execution_timeout + TIMEOUT_CHECK_SECONDS + FIRST_RETRY_DELAY_SECONDS
        self.settings = {
            "execution_timeout_seconds": execution_timeout,
            "first_retry_delay_seconds": FIRST_RETRY_DELAY_SECONDS,
            "max_retry_delay_seconds": 60,
            "retries": 11,
            "silent_worker_reassigned_after_seconds": "30 (fixed)",
            "message_queue": "postgres",
            "trigger_attempts": 1,
            "idempotency_key_ttl_hours": 24,
            "connect_timeout": connect_timeout,
            "read_timeout": read_timeout,
            "slots": slots,
        }
        self._container = f"harness-hatchet-{self._db_name}"
        self._env = {
            "HARNESS_CONNECT_TIMEOUT": str(connect_timeout),
            "HARNESS_READ_TIMEOUT": str(read_timeout),
            "HARNESS_EXECUTION_TIMEOUT": str(execution_timeout),
            "HARNESS_SLOTS": str(slots),
            "HATCHET_CLIENT_TLS_STRATEGY": "none",
            "SOURCE_SECRET": self.source_secret,
            "PYTHONPATH": os.pathsep.join([str(envs.app_dir(SYSTEM)), str(REPO_ROOT)]),
        }
        self._engine_started = False

    def setup(
        self, receiver_url: str, log_dir: Path, *, database: tuple[str, int] | None = None
    ) -> None:
        envs.prepare(SYSTEM)
        self.create_database(log_dir, database)
        grpc_port, api_port, health_port = free_port(), free_port(), free_port()
        engine = self.spawn(
            "engine",
            [
                "docker",
                "run",
                "--rm",
                "--name",
                self._container,
                "--add-host=host.docker.internal:host-gateway",
                "-p",
                f"127.0.0.1:{grpc_port}:7070",
                "-p",
                f"127.0.0.1:{health_port}:8733",
                "-p",
                f"127.0.0.1:{api_port}:8888",
                "-e",
                f"DATABASE_URL={_from_container(self.process_db_url)}",
                "-e",
                "SERVER_MSGQUEUE_KIND=postgres",
                "-e",
                "SERVER_GRPC_PORT=7070",
                "-e",
                "SERVER_GRPC_BIND_ADDRESS=0.0.0.0",
                "-e",
                "SERVER_GRPC_INSECURE=t",
                "-e",
                f"SERVER_GRPC_BROADCAST_ADDRESS=127.0.0.1:{grpc_port}",
                "-e",
                "SERVER_INTERNAL_CLIENT_INTERNAL_GRPC_BROADCAST_ADDRESS=localhost:7070",
                "-e",
                f"SERVER_URL=http://127.0.0.1:{api_port}",
                "-e",
                "SERVER_AUTH_COOKIE_DOMAIN=localhost",
                "-e",
                "SERVER_AUTH_COOKIE_INSECURE=t",
                "-e",
                "SERVER_AUTH_SET_EMAIL_VERIFIED=t",
                IMAGE,
            ],
        )
        self._engine_started = True
        self._wait_until_ready(engine, health_port)
        token = (
            subprocess.run(  # noqa: S603
                [  # noqa: S607
                    "docker",
                    "exec",
                    self._container,
                    "/hatchet-admin",
                    "token",
                    "create",
                    "--config",
                    "/config",
                    "--tenant-id",
                    TENANT,
                    "--name",
                    "harness",
                ],
                capture_output=True,
                text=True,
                check=True,
            )
            .stdout.strip()
            .splitlines()[-1]
        )
        self._env.update(
            {
                "RECEIVER_URL": receiver_url,
                "HATCHET_CLIENT_TOKEN": token,
                "HATCHET_CLIENT_HOST_PORT": f"127.0.0.1:{grpc_port}",
            }
        )
        subprocess.run(  # noqa: S603
            [str(envs.python(SYSTEM)), "register.py"],
            env={**os.environ, **self._env},
            cwd=envs.app_dir(SYSTEM),
            capture_output=True,
            check=True,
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
            env={**self._env, "HATCHET_CLIENT_TENACITY_MAX_ATTEMPTS": "1"},
            cwd=envs.app_dir(SYSTEM),
        )
        wait_for_port(self.port, ingest)

    def _wait_until_ready(self, engine: Process, health_port: int) -> None:
        """The engine migrates its schema and seeds a tenant before it serves; its health
        endpoint answers 200 on /ready once it does."""
        deadline = time.monotonic() + ENGINE_READY_SECONDS
        while time.monotonic() < deadline:
            if engine.poll() is not None:
                raise RuntimeError(f"the Hatchet engine exited ({engine.returncode})")
            try:
                with urllib.request.urlopen(
                    f"http://127.0.0.1:{health_port}/ready", timeout=2
                ) as response:
                    if response.status == 200:
                        return
            except (urllib.error.URLError, OSError):
                pass
            time.sleep(0.2)
        raise TimeoutError(f"the Hatchet engine was not ready after {ENGINE_READY_SECONDS}s")

    def start_worker(self, name: str) -> Process:
        return self.spawn(
            name,
            [str(envs.python(SYSTEM)), "worker.py"],
            env={**self._env, "HARNESS_WORKER_NAME": name},
            cwd=envs.app_dir(SYSTEM),
        )

    def diagnose(self, events: Sequence[str]) -> dict[str, str]:
        if not events:
            return {}
        with psycopg.connect(self.db_url) as conn:
            rows = conn.execute(
                "SELECT k.key, coalesce(o.readable_status::text, 'stored')"
                " FROM v1_idempotency_key k"
                " LEFT JOIN v1_tasks_olap o ON o.external_id = k.claimed_by_external_id"
                " WHERE k.key = ANY(%s)",
                ([KEY_PREFIX + e for e in events],),
            ).fetchall()
        found = {r[0].removeprefix(KEY_PREFIX): r[1] for r in rows}
        return {e: found.get(e, "not stored") for e in events}

    def idle(self) -> bool:
        """Nothing queued, assigned or waiting for a retry."""
        try:
            with psycopg.connect(self.db_url, connect_timeout=2) as conn:
                row = conn.execute(
                    "SELECT NOT EXISTS (SELECT 1 FROM v1_queue_item)"
                    " AND NOT EXISTS (SELECT 1 FROM v1_task_runtime)"
                    " AND NOT EXISTS (SELECT 1 FROM v1_retry_queue_item)"
                ).fetchone()
        except psycopg.Error:
            return False
        return bool(row and row[0])

    def evidence(self) -> dict[str, int]:
        with psycopg.connect(self.db_url) as conn:
            row = conn.execute(
                "SELECT (SELECT count(*) FROM v1_tasks_olap WHERE readable_status = 'FAILED'),"
                " (SELECT coalesce(sum(retry_count), 0) FROM v1_task),"
                " (SELECT count(*) FROM v1_task_events_olap WHERE event_type = 'TIMED_OUT'),"
                " (SELECT coalesce(sum(internal_retry_count), 0) FROM v1_task)"
            ).fetchone()
        assert row is not None
        return {
            "tasks_failed": int(row[0]),
            "attempts_retried": int(row[1]),
            "attempts_timed_out": int(row[2]),
            "attempts_reassigned": int(row[3]),
        }

    def versions(self) -> dict[str, str]:
        return {
            "harness": repo_version(),
            "hatchet-engine": ENGINE,
            "hatchet-sdk": envs.package_version(SYSTEM, "hatchet-sdk"),
            "postgresql": self.postgres_version(),
        }

    def teardown(self) -> None:
        if self._engine_started:
            subprocess.run(  # noqa: S603
                ["docker", "rm", "--force", self._container],  # noqa: S607
                capture_output=True,
                check=False,
            )
            self._engine_started = False
        super().teardown()
