"""Hatchet under the harness: its ingest keeps the same contract as hookgate's, and whole runs
against a real engine and real workers. They need Docker, for the engine, and Hatchet's own
environment, built with ``python -m harness --system hatchet --prepare``."""

import shutil
import time
from pathlib import Path

import httpx
import psycopg
import pytest

from harness import envs, scenarios, signing
from harness.receiver import CountingReceiver
from harness.systems.hatchet import HatchetSystem

pytestmark = pytest.mark.skipif(
    not envs.ready("hatchet") or shutil.which("docker") is None,
    reason="needs Docker and: python -m harness --system hatchet --prepare",
)


def _system(database_url: str) -> HatchetSystem:
    return HatchetSystem(database_url, connect_timeout=0.3, read_timeout=0.3, execution_timeout=3)


def _post(system: HatchetSystem, event: str, *, secret: str | None = None) -> int:
    body = f'{{"id": "{event}"}}'.encode()
    headers = signing.headers(secret or system.source_secret, event, int(time.time()), body)
    return httpx.post(system.ingest_url, content=body, headers=headers, timeout=5).status_code


def test_ingest_verifies_and_triggers_one_run_per_webhook_id(
    database_url: str, tmp_path: Path
) -> None:
    receiver = CountingReceiver().start()
    system = _system(database_url)
    try:
        system.setup(receiver.url, tmp_path)
        assert _post(system, "e1") == 202
        assert _post(system, "e1") == 202  # the sender's retry: refused by its key, not a new run
        assert _post(system, "e2", secret=signing.new_secret()) == 401
        with psycopg.connect(system.db_url) as conn:
            tasks = conn.execute("SELECT count(*) FROM v1_task").fetchone()
            keys = conn.execute("SELECT key FROM v1_idempotency_key").fetchall()
        assert tasks == (1,)
        assert keys == [("deliver:e1",)]
    finally:
        system.teardown()
        receiver.close()


def test_kill_worker_loses_nothing(database_url: str, tmp_path: Path) -> None:
    result = scenarios.run(
        _system(database_url), fault="kill-worker", seed=3, events=30, log_dir=tmp_path
    )
    m = result.measures
    assert m.acknowledged == 30
    assert m.missing == ()
    # The killed worker's attempts are taken back and run again; the receiver had already
    # counted their requests.
    assert m.duplicates >= 1
    assert result.worker_restarts == 0
