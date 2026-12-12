"""One run: send the workload, inject one fault at a known moment, observe, measure.

Faults:

* ``none``: the baseline. Nothing is injected; it shows what the harness counts when nothing
  goes wrong.
* ``kill-worker``: SIGKILL the only worker while the receiver holds requests it sent; the
  supervisor starts it again at once, under the same name.
* ``pause-worker``: SIGSTOP the only worker while the receiver holds its requests, start a
  second one, and SIGCONT the first after its leases have expired. This is what a long
  garbage-collection pause or a frozen VM looks like to the rest of the system.
* ``restart-postgres``: stop the PostgreSQL server (a fast shutdown: open sessions are ended and
  their transactions rolled back), let the receiver answer the requests it holds while the
  database is down, keep it down for a while (longer than a lease by default), then start it
  again. Needs the server's Docker container.
* ``drop-after-commit``: every connection the system has open to PostgreSQL is cut right after
  the server confirms its next commit, before the confirmation reaches the system: an explicit
  COMMIT, or a statement that PostgreSQL committed on its own because the client is in
  autocommit mode. The work is stored; the system cannot know it.
* ``partition``: the network between the workers and the receiver drops everything in both
  directions for a while. Requests already received are answered into the void; the
  connections that lived through it are reset when it heals.

The fault fires when the receiver gets its ``n``-th request, with ``n`` drawn from the seed
between 20 % and 60 % of the workload, so every run is mid-delivery and reproducible. From then
on the receiver holds requests until the fault is in place.

Workers run under a supervisor (``harness.supervisor``) that restarts any worker that exits on
its own; those restarts are counted in the result.

Before the workload, one warm-up webhook goes through the whole system, and the workload starts
once it has arrived. Systems take different times to start a worker; without the warm-up, that
time would count as the first events' wait.
"""

from __future__ import annotations

import random
import signal
import subprocess
import threading
import time
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path

from harness.metrics import Measures, measure
from harness.proxies import PostgresProxy, TcpProxy
from harness.receiver import WARMUP_PREFIX, CountingReceiver, url_for
from harness.supervisor import Supervisor
from harness.systems import System
from harness.systems.base import signal_group
from harness.workload import Ack, send_events

FAULTS = (
    "none",
    "kill-worker",
    "pause-worker",
    "restart-postgres",
    "drop-after-commit",
    "partition",
)
PAUSE_PAST_LEASE_SECONDS = 2.0
PARTITION_SECONDS = 10.0
POSTGRES_DOWN_SECONDS = 10.0
SEND_RATE = 50.0  # webhooks a second: 200 take 4 s, well within every system measured
QUIET_SECONDS = 2.0  # the receiver must be this quiet, and the system idle, to end a run
OBSERVE_LIMIT_SECONDS = 180.0  # after the fault; whatever has not arrived by then is stuck
WORKER = "worker-1"
WARMUP_LIMIT_SECONDS = 60.0


@dataclass(frozen=True)
class RunResult:
    system: str
    fault: str
    seed: int
    events: int
    fault_at_reception: int | None
    measures: Measures
    settled_seconds: float | None  # fault -> the last request of any kind, duplicates included
    missing_by_system_state: dict[str, int] = field(default_factory=dict)
    evidence: dict[str, int] = field(default_factory=dict)
    fault_seconds: float | None = None  # how long the fault lasted, where it lasts
    commits_cut: int | None = None  # drop-after-commit: connections cut after a commit
    # The raw timeline, in seconds since the first webhook was sent, so every measure above can
    # be recomputed and every duplicate traced: (event, last status or None, at) per event sent
    # to ingest, (event, at) per request that reached the receiver.
    fault_at_seconds: float | None = None
    requests_cut_off: int = 0  # cut off mid-body by the fault; not counted as received
    worker_restarts: int = 0  # workers that exited on their own and were started again
    warmup_seconds: float | None = None  # the warm-up webhook, from sending to arrival
    acks: tuple[tuple[str, int | None, float], ...] = ()
    receptions: tuple[tuple[str, float], ...] = ()


@dataclass
class _Fault:
    at: float | None = None
    seconds: float | None = None


def run(
    system: System,
    *,
    fault: str,
    seed: int,
    events: int,
    log_dir: Path,
    partition_seconds: float = PARTITION_SECONDS,
    postgres_container: str | None = None,
    postgres_down_seconds: float = POSTGRES_DOWN_SECONDS,
    rate: float | None = None,
) -> RunResult:
    if fault not in FAULTS:
        raise ValueError(f"unknown fault {fault!r}; choose from {', '.join(FAULTS)}")
    if fault == "restart-postgres" and not postgres_container:
        raise ValueError("restart-postgres needs the PostgreSQL server's Docker container")
    rng = random.Random(seed)  # noqa: S311 - a reproducible schedule, not a secret
    hold_at = None if fault == "none" else rng.randint(max(1, events // 5), max(1, events * 3 // 5))
    ids = [f"s{seed}-e{i}" for i in range(events)]
    receiver = CountingReceiver(hold_at=hold_at).start()
    network = TcpProxy(receiver.address) if fault == "partition" else None
    database = PostgresProxy(system.database_server) if fault == "drop-after-commit" else None
    supervisor: Supervisor | None = None
    acks: list[Ack] = []
    injected = _Fault()
    log_dir.mkdir(parents=True, exist_ok=True)
    try:
        system.setup(
            url_for(network.address) if network else receiver.url,
            log_dir,
            database=database.address if database else None,
        )
        supervisor = Supervisor(system)
        warming = time.monotonic()
        supervisor.start(WORKER)
        warmup = f"{WARMUP_PREFIX}s{seed}"
        send_events(system.ingest_url, system.source_secret, [warmup])
        if not receiver.wait_for_warmup(warmup, WARMUP_LIMIT_SECONDS):
            raise RuntimeError(f"the warm-up webhook did not arrive in {WARMUP_LIMIT_SECONDS}s")
        warmup_seconds = time.monotonic() - warming
        sender = threading.Thread(
            target=lambda: acks.extend(
                send_events(system.ingest_url, system.source_secret, ids, rate=rate)
            )
        )
        started = time.monotonic()
        sender.start()
        if hold_at is not None:
            if not receiver.triggered.wait(timeout=120):
                raise RuntimeError(f"the receiver never got request {hold_at}")
            if fault == "kill-worker":
                injected = _Fault(at=supervisor.kill(WORKER))
                receiver.release()
            elif fault == "pause-worker":
                injected = _pause_worker(system, supervisor, receiver)
            elif fault == "restart-postgres":
                assert postgres_container is not None
                injected = _restart_postgres(postgres_container, receiver, postgres_down_seconds)
            elif fault == "drop-after-commit":
                assert database is not None
                database.arm()
                injected = _Fault(at=time.monotonic())
                receiver.release()
            else:
                assert network is not None
                injected = _partition(network, receiver, partition_seconds)
        sender.join()
        _observe(system, receiver, since=injected.at or started)
        supervisor.close()

        fault_at = injected.at
        receptions = receiver.snapshot()
        measures = measure(acks, receptions, fault_at=fault_at)
        settled = None
        if fault_at is not None and receptions:
            settled = max(0.0, receptions[-1].at - fault_at)
        diagnosis = Counter(system.diagnose(measures.missing).values())
        return RunResult(
            system=system.name,
            fault=fault,
            seed=seed,
            events=events,
            fault_at_reception=hold_at,
            measures=measures,
            settled_seconds=settled,
            missing_by_system_state=dict(diagnosis),
            evidence=system.evidence(),
            fault_seconds=injected.seconds,
            commits_cut=database.commits_cut if database else None,
            fault_at_seconds=None if fault_at is None else _ms(fault_at - started),
            requests_cut_off=receiver.cut_off,
            worker_restarts=supervisor.unexpected_exits,
            warmup_seconds=_ms(warmup_seconds),
            acks=tuple((a.event, a.status, _ms(a.at - started)) for a in acks),
            receptions=tuple((r.event, _ms(r.at - started)) for r in receptions),
        )
    finally:
        if supervisor is not None:
            supervisor.close()
        receiver.close()
        for proxy in (network, database):
            if proxy is not None:
                proxy.close()
        system.teardown()


def _ms(seconds: float) -> float:
    return round(seconds, 3)


def _pause_worker(system: System, supervisor: Supervisor, receiver: CountingReceiver) -> _Fault:
    victim = supervisor.process(WORKER)
    signal_group(victim, signal.SIGSTOP)
    at = time.monotonic()
    supervisor.start("worker-2")
    receiver.release()
    time.sleep(system.lease_seconds + PAUSE_PAST_LEASE_SECONDS)
    signal_group(victim, signal.SIGCONT)
    return _Fault(at=at, seconds=_ms(time.monotonic() - at))


def _docker(*args: str, check: bool = True) -> int:
    done = subprocess.run(  # noqa: S603
        ["docker", *args],  # noqa: S607
        capture_output=True,
        check=check,
        timeout=120,
    )
    return done.returncode


def _restart_postgres(container: str, receiver: CountingReceiver, down: float) -> _Fault:
    """Down from the moment the stop begins until the server accepts connections again."""
    at = time.monotonic()
    _docker("stop", container)  # the postgres image stops with SIGINT: a fast shutdown
    receiver.release()  # the worker gets its answers while it cannot record them
    time.sleep(max(0.0, down - (time.monotonic() - at)))
    _docker("start", container)
    deadline = time.monotonic() + 60
    while _docker("exec", container, "pg_isready", "-q", check=False) != 0:
        if time.monotonic() > deadline:
            raise RuntimeError(f"PostgreSQL in {container} did not come back within 60s")
        time.sleep(0.1)
    return _Fault(at=at, seconds=_ms(time.monotonic() - at))


def _partition(network: TcpProxy, receiver: CountingReceiver, seconds: float) -> _Fault:
    network.partition()
    at = time.monotonic()
    receiver.release()  # the receiver answers what it holds, and the answers are lost
    time.sleep(seconds)
    network.heal()
    return _Fault(at=at, seconds=_ms(time.monotonic() - at))


def _observe(system: System, receiver: CountingReceiver, *, since: float) -> None:
    """Wait until the system has no work left and the receiver has been quiet for a moment, so
    late retries and re-deliveries are counted, or until a hard limit after the fault."""
    deadline = since + OBSERVE_LIMIT_SECONDS
    while time.monotonic() < deadline:
        receptions = receiver.snapshot()
        last = receptions[-1].at if receptions else since
        if time.monotonic() - max(last, since) > QUIET_SECONDS and system.idle():
            return
        time.sleep(0.2)
