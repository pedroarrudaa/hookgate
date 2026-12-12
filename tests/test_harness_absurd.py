"""Absurd under the harness: its ingest keeps the same contract as hookgate's, and whole runs
against real Absurd processes. They need Absurd's own environment, built with
``python -m harness --system absurd --prepare``."""

import time
from pathlib import Path

import httpx
import psycopg
import pytest

from harness import envs, scenarios, signing
from harness.receiver import CountingReceiver
from harness.systems.absurd import AbsurdSystem

pytestmark = pytest.mark.skipif(
    not envs.ready("absurd"),
    reason="build it with: python -m harness --system absurd --prepare",
)


# Short timeouts and a 3 s claim, so a run takes seconds.
def _system(database_url: str) -> AbsurdSystem:
    return AbsurdSystem(database_url, connect_timeout=0.3, read_timeout=0.3, claim_timeout=3)


def _post(system: AbsurdSystem, event: str, *, secret: str | None = None) -> int:
    body = f'{{"id": "{event}"}}'.encode()
    headers = signing.headers(secret or system.source_secret, event, int(time.time()), body)
    return httpx.post(system.ingest_url, content=body, headers=headers, timeout=5).status_code


def test_ingest_verifies_and_spawns_one_task_per_webhook_id(
    database_url: str, tmp_path: Path
) -> None:
    receiver = CountingReceiver().start()
    system = _system(database_url)
    try:
        system.setup(receiver.url, tmp_path)
        assert _post(system, "e1") == 202
        assert _post(system, "e1") == 202  # the sender's retry: the same task, not a new one
        assert _post(system, "e2", secret=signing.new_secret()) == 401
        with psycopg.connect(system.db_url) as conn:
            rows = conn.execute("SELECT idempotency_key, state FROM absurd.t_deliveries").fetchall()
        assert rows == [("e1", "pending")]  # no worker yet
    finally:
        system.teardown()
        receiver.close()


def test_kill_worker_loses_nothing_once_the_claim_expires(
    database_url: str, tmp_path: Path
) -> None:
    result = scenarios.run(
        _system(database_url), fault="kill-worker", seed=3, events=30, log_dir=tmp_path
    )
    m = result.measures
    assert m.acknowledged == 30
    assert m.missing == ()
    # The killed worker's runs are failed once their claim expires and tried again; the
    # receiver had already counted their requests.
    assert m.duplicates >= 1
    assert result.evidence["claims_expired"] >= 1
