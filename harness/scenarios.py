"""One run: send the workload, inject one fault at a known moment, observe, measure.

Faults (part 1 of cycle 2; the network and database faults come next):

* ``none``: the baseline. Nothing is injected; it shows what the harness counts when nothing
  goes wrong.
* ``kill-worker``: SIGKILL the only worker while the receiver holds requests it sent, then start
  a replacement, as a supervisor would.
* ``pause-worker``: SIGSTOP the only worker while the receiver holds its requests, start a
  second one, and SIGCONT the first after its leases have expired. This is what a long
  garbage-collection pause or a frozen VM looks like to the rest of the system.

The fault fires when the receiver gets its ``n``-th request, with ``n`` drawn from the seed
between 20 % and 60 % of the workload, so every run is mid-delivery and reproducible.
"""

from __future__ import annotations

import random
import signal
import threading
import time
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path

from harness.metrics import Measures, measure
from harness.receiver import CountingReceiver
from harness.systems import Process, System
from harness.workload import Ack, send_events

FAULTS = ("none", "kill-worker", "pause-worker")
PAUSE_PAST_LEASE_SECONDS = 2.0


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
    # The raw timeline, in seconds since the first webhook was sent, so every measure above can
    # be recomputed and every duplicate traced: (event, status or None, at) per answer from
    # ingest, (event, at) per request that reached the receiver.
    fault_at_seconds: float | None = None
    requests_cut_off: int = 0  # cut off mid-body by the fault; not counted as received
    acks: tuple[tuple[str, int | None, float], ...] = ()
    receptions: tuple[tuple[str, float], ...] = ()


def run(system: System, *, fault: str, seed: int, events: int, log_dir: Path) -> RunResult:
    if fault not in FAULTS:
        raise ValueError(f"unknown fault {fault!r}; choose from {', '.join(FAULTS)}")
    rng = random.Random(seed)  # noqa: S311 - a reproducible schedule, not a secret
    hold_at = None if fault == "none" else rng.randint(max(1, events // 5), max(1, events * 3 // 5))
    ids = [f"s{seed}-e{i}" for i in range(events)]
    receiver = CountingReceiver(hold_at=hold_at).start()
    workers: list[Process] = []
    acks: list[Ack] = []
    fault_at: float | None = None
    log_dir.mkdir(parents=True, exist_ok=True)
    try:
        system.setup(receiver.url, log_dir)
        workers.append(system.start_worker())
        sender = threading.Thread(
            target=lambda: acks.extend(send_events(system.ingest_url, system.source_secret, ids))
        )
        started = time.monotonic()
        sender.start()
        if hold_at is not None:
            if not receiver.triggered.wait(timeout=120):
                raise RuntimeError(f"the receiver never got request {hold_at}")
            fault_at = _inject(fault, system, workers, receiver)
        sender.join()
        _observe(receiver, acks, since=fault_at or started, lease=system.lease_seconds)
        for w in workers:
            system.stop_worker(w)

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
            fault_at_seconds=None if fault_at is None else _ms(fault_at - started),
            requests_cut_off=receiver.cut_off,
            acks=tuple((a.event, a.status, _ms(a.at - started)) for a in acks),
            receptions=tuple((r.event, _ms(r.at - started)) for r in receptions),
        )
    finally:
        receiver.close()
        system.teardown()


def _ms(seconds: float) -> float:
    return round(seconds, 3)


def _inject(
    fault: str, system: System, workers: list[Process], receiver: CountingReceiver
) -> float:
    victim = workers[0]
    if fault == "kill-worker":
        victim.send_signal(signal.SIGKILL)
        victim.wait()
        at = time.monotonic()
        workers.append(system.start_worker())
        receiver.release()
        return at
    # pause-worker
    victim.send_signal(signal.SIGSTOP)
    at = time.monotonic()
    workers.append(system.start_worker())
    receiver.release()
    time.sleep(system.lease_seconds + PAUSE_PAST_LEASE_SECONDS)
    victim.send_signal(signal.SIGCONT)
    return at


def _observe(receiver: CountingReceiver, acks: list[Ack], *, since: float, lease: float) -> None:
    """Wait until every acknowledged event has arrived and the receiver has been quiet for longer
    than a lease (so re-deliveries of expired leases are counted), or until a hard deadline."""
    acknowledged = {a.event for a in acks if a.acknowledged}
    quiet_for = lease + 2.0
    deadline = since + 3 * lease + 30.0
    while time.monotonic() < deadline:
        receptions = receiver.snapshot()
        arrived = {r.event for r in receptions}
        last = receptions[-1].at if receptions else since
        if acknowledged <= arrived and time.monotonic() - max(last, since) > quiet_for:
            return
        time.sleep(0.1)
