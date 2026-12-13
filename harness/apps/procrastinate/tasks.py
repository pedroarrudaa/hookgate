"""Procrastinate under the harness: one task that delivers a webhook with one HTTP POST.

Written the way Procrastinate's documentation (3.12) recommends:

* The task is async, so one worker runs several at once; the docs advise against concurrency
  with blocking synchronous tasks.
  https://procrastinate.readthedocs.io/en/stable/howto/production/concurrency.html
* A killed worker's jobs stay in ``doing`` until something retries them. The docs give a
  periodic task for that; here it runs every second, and a job counts as stalled after 8 s
  without its worker's heartbeat (the default is 30 s), the same recovery budget as hookgate's
  8 s lease in the harness. The heartbeat settings are adjusted with it, as the docs ask.
  https://procrastinate.readthedocs.io/en/stable/howto/production/retry_stalled_jobs.html
* One HTTP client per worker process, shared by its jobs, so connections to the
  receiver are reused, as hookgate's worker reuses them.
* Retries: 11 after the first try (12 attempts, as hookgate), waiting 2^(n+1) s.
  https://procrastinate.readthedocs.io/en/stable/howto/advanced/retry.html
"""

from __future__ import annotations

import os

import httpx
import procrastinate

STALLED_AFTER = float(os.environ.get("HARNESS_STALLED_AFTER", "8"))
HEARTBEAT_EVERY = float(os.environ.get("HARNESS_HEARTBEAT_EVERY", "2"))
TIMEOUT = httpx.Timeout(
    float(os.environ.get("HARNESS_READ_TIMEOUT", "2")),
    connect=float(os.environ.get("HARNESS_CONNECT_TIMEOUT", "1")),
)
CONCURRENCY = int(os.environ.get("HARNESS_CONCURRENCY", "8"))
LIMITS = httpx.Limits(max_connections=CONCURRENCY, max_keepalive_connections=CONCURRENCY)
_client: httpx.AsyncClient | None = None

app = procrastinate.App(
    connector=procrastinate.PsycopgConnector(conninfo=os.environ["DATABASE_URL"]),
    worker_defaults={
        "update_heartbeat_interval": HEARTBEAT_EVERY,
        "stalled_worker_timeout": STALLED_AFTER,
    },
)


def client() -> httpx.AsyncClient:
    """The worker's one HTTP client, made on first use in its event loop."""
    global _client
    if _client is None:
        _client = httpx.AsyncClient(timeout=TIMEOUT, limits=LIMITS, follow_redirects=False)
    return _client


@app.task(name="deliver", retry=procrastinate.RetryStrategy(max_attempts=11, exponential_wait=2))
async def deliver(event: str, body: str) -> None:
    response = await client().post(
        os.environ["RECEIVER_URL"],
        content=body.encode(),
        headers={"content-type": "application/json", "webhook-id": event},
    )
    response.raise_for_status()


@app.periodic(cron="* * * * * *")
@app.task(name="retry_stalled_jobs", queueing_lock="retry_stalled_jobs", pass_context=True)
async def retry_stalled_jobs(context: procrastinate.JobContext, timestamp: int) -> None:
    for job in await app.job_manager.get_stalled_jobs(seconds_since_heartbeat=STALLED_AFTER):
        await app.job_manager.retry_job(job)
