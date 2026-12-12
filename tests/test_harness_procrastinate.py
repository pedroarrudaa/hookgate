"""Procrastinate under the harness: its ingest keeps the same contract as hookgate's, and whole
runs against real Procrastinate processes. They need Procrastinate's own environment, built
with ``python -m harness --system procrastinate --prepare``."""

import time
from pathlib import Path

import httpx
import psycopg
import pytest

from harness import envs, scenarios, signing
from harness.receiver import CountingReceiver
from harness.systems.procrastinate import ProcrastinateSystem

pytestmark = pytest.mark.skipif(
    not envs.ready("procrastinate"),
    reason="build it with: python -m harness --system procrastinate --prepare",
)


# Short timeouts and a 3 s stalled threshold, so a run takes seconds.
def _system(database_url: str) -> ProcrastinateSystem:
    return ProcrastinateSystem(
        database_url,
        connect_timeout=0.3,
        read_timeout=0.3,
        stalled_after=3.0,
        heartbeat_every=1.0,
    )


def _post(system: ProcrastinateSystem, event: str, *, secret: str | None = None) -> int:
    body = f'{{"id": "{event}"}}'.encode()
    headers = signing.headers(secret or system.source_secret, event, int(time.time()), body)
    return httpx.post(system.ingest_url, content=body, headers=headers, timeout=5).status_code


def test_ingest_verifies_stores_once_and_defers_one_job(database_url: str, tmp_path: Path) -> None:
    receiver = CountingReceiver().start()
    system = _system(database_url)
    try:
        system.setup(receiver.url, tmp_path)
        assert _post(system, "e1") == 202
        assert _post(system, "e1") == 200  # the sender's retry: acknowledged, not deferred again
        assert _post(system, "e2", secret=signing.new_secret()) == 401
        with psycopg.connect(system.db_url) as conn:
            jobs = conn.execute(
                "SELECT args->>'event' FROM procrastinate_jobs WHERE task_name = 'deliver'"
            ).fetchall()
        assert jobs == [("e1",)]
    finally:
        system.teardown()
        receiver.close()


def test_kill_worker_loses_nothing_once_stalled_jobs_are_retried(
    database_url: str, tmp_path: Path
) -> None:
    result = scenarios.run(
        _system(database_url), fault="kill-worker", seed=3, events=30, log_dir=tmp_path
    )
    m = result.measures
    assert m.acknowledged == 30
    assert m.missing == ()
    # The killed worker's jobs stay in "doing" until the periodic check retries them, and the
    # receiver had already counted their requests.
    assert m.duplicates >= 1
    assert result.worker_restarts == 0


def test_pause_worker_loses_nothing(database_url: str, tmp_path: Path) -> None:
    result = scenarios.run(
        _system(database_url), fault="pause-worker", seed=4, events=30, log_dir=tmp_path
    )
    assert result.measures.acknowledged == 30
    assert result.measures.missing == ()
    assert result.measures.duplicates >= 1
