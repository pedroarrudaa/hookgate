"""DBOS under the harness: its ingest keeps the same contract as hookgate's, and whole runs
against real DBOS processes. They need DBOS's own environment, built with
``python -m harness --system dbos --prepare``."""

import time
from pathlib import Path

import httpx
import psycopg
import pytest

from harness import envs, scenarios, signing, throughput
from harness.receiver import CountingReceiver
from harness.systems.dbos import DBOSSystem

pytestmark = pytest.mark.skipif(
    not envs.ready("dbos"),
    reason="build it with: python -m harness --system dbos --prepare",
)


def _system(database_url: str) -> DBOSSystem:
    return DBOSSystem(database_url, connect_timeout=0.3, read_timeout=0.3)


def _post(system: DBOSSystem, event: str, *, secret: str | None = None) -> int:
    body = f'{{"id": "{event}"}}'.encode()
    headers = signing.headers(secret or system.source_secret, event, int(time.time()), body)
    return httpx.post(system.ingest_url, content=body, headers=headers, timeout=5).status_code


def test_ingest_verifies_and_enqueues_one_workflow_per_webhook_id(
    database_url: str, tmp_path: Path
) -> None:
    receiver = CountingReceiver().start()
    system = _system(database_url)
    try:
        system.setup(receiver.url, tmp_path)
        assert _post(system, "e1") == 202
        assert _post(system, "e1") == 202  # the sender's retry: the same workflow, not a new one
        assert _post(system, "e2", secret=signing.new_secret()) == 401
        with psycopg.connect(system.db_url) as conn:
            rows = conn.execute(
                "SELECT workflow_uuid, status FROM dbos.workflow_status WHERE name = 'deliver'"
            ).fetchall()
        assert rows == [("e1", "ENQUEUED")]  # no worker yet
    finally:
        system.teardown()
        receiver.close()


def test_kill_worker_loses_nothing_once_the_worker_is_back(
    database_url: str, tmp_path: Path
) -> None:
    result = scenarios.run(
        _system(database_url), fault="kill-worker", seed=3, events=30, log_dir=tmp_path
    )
    m = result.measures
    assert m.acknowledged == 30
    assert m.missing == ()
    # The worker comes back under the same executor ID and recovers its pending workflows; the
    # receiver had already counted their requests.
    assert m.duplicates >= 1
    assert result.worker_restarts == 0


def test_drain_ends_once_the_backlog_is_delivered(database_url: str, tmp_path: Path) -> None:
    # The warm-up worker is stopped only once its workflow is recorded done; stopped earlier,
    # the workflow stays pending under an executor that never returns, and the drain waits
    # out its limit for the system to go idle.
    started = time.monotonic()
    point = throughput.drain(
        _system(database_url), workers=1, repeat=1, backlog=50, log_dir=tmp_path
    )
    assert (point.acknowledged, point.missing, point.duplicates) == (50, 0, 0)
    assert time.monotonic() - started < throughput.QUIET_LIMIT_SECONDS
