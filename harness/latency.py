"""``python -m harness.latency``: how long a webhook takes to arrive, at a fixed rate.

Each point is one stream on a fresh database (ADR-0006):

1. ingest and ``n`` workers start, and a warm-up webhook goes through them;
2. a sender process sends webhooks at an average rate for a fixed time, each at a moment drawn
   beforehand from a seed, whether or not the earlier ones were answered;
3. the receiver records when each event first arrives;
4. once every acknowledged event has arrived and the system has no work left, the point ends.

Latency runs from the moment a webhook was *due* to be sent to its first arrival. A system that
answers slowly holds the sender back; counted from the moment the sender got round to it, that
wait would disappear from the numbers. ``--calibrate`` measures the instrument instead: the same
sender posts straight to the receiver, with no system in between.
"""

from __future__ import annotations

import argparse
import itertools
import math
import multiprocessing
import os
import random
import statistics
import sys
import threading
import time
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from multiprocessing.connection import Connection
from pathlib import Path
from typing import Any

import httpx

from harness import envs, report, signing
from harness.receiver import WARMUP_PREFIX, CountingReceiver, Reception
from harness.supervisor import Supervisor
from harness.systems import System
from harness.systems.base import repo_version
from harness.throughput import (
    WARMUP_LIMIT_SECONDS,
    Awake,
    dump,
    wait_for_idle,
    wait_until_all_arrived,
    wait_until_quiet,
)
from harness.workload import send_events, send_one

RATES = (50.0, 200.0)
WORKER_COUNTS = (1, 4)
SECONDS = 30.0
REPEATS = 3
SEED = 1
SENDER_THREADS = 32  # webhooks that can be waiting for ingest's answer at once
LEAD_SECONDS = 0.5  # from the sender being ready to the first moment of the schedule
ARRIVAL_LIMIT_SECONDS = 120.0  # after the last webhook was due
BEHIND_SECONDS = 1.0  # more work than this waiting when the sending ends: it fell behind


@dataclass(frozen=True)
class Sent:
    """One webhook, in seconds of ``time.monotonic()``, a clock all processes share."""

    event: str
    due: float
    sent: float
    answered: float
    acknowledged: bool
    attempts: int


@dataclass(frozen=True)
class Point:
    system: str
    workers: int  # 0 for the calibration, which has none
    rate: float  # webhooks a second, on average
    repeat: int
    sent: int
    acknowledged: int
    p50_ms: float | None  # due -> first arrival; None when that event never arrived
    p99_ms: float | None
    max_ms: float | None
    ingest_p50_ms: float | None  # sent -> ingest's answer
    ingest_p99_ms: float | None
    sender_late_p99_ms: float | None  # due -> sent: the schedule slipping
    waiting_at_end: int  # acknowledged and not arrived when the last webhook was due
    duplicates: int
    missing: int
    sender_retries: int
    worker_restarts: int = 0
    # Every webhook as (number, due, sent, answered, first arrival), in seconds since the start
    # of the schedule. The last is None for one that never arrived.
    events: tuple[tuple[int, float, float, float, float | None], ...] = ()

    @property
    def fell_behind(self) -> bool:
        return self.waiting_at_end > self.rate * BEHIND_SECONDS


def schedule(rate: float, seconds: float, seed: str) -> list[float]:
    """When each webhook is due, in seconds from the start: ``rate * seconds`` moments drawn
    uniformly over the time and sorted, which is how independent senders arrive (a Poisson
    process, given its count). An even gap would keep step with a worker that polls."""
    draw = random.Random(seed)  # noqa: S311
    return sorted(draw.uniform(0.0, seconds) for _ in range(round(rate * seconds)))


def percentile(values: Sequence[float], q: float) -> float | None:
    """The nearest-rank percentile: a value that was measured, never one between two. A webhook
    that never arrived counts as infinitely late, and a percentile that lands on one is None."""
    if not values:
        return None
    value = sorted(values)[max(0, math.ceil(q * len(values)) - 1)]
    return None if math.isinf(value) else value


def measure(
    *,
    system: str,
    workers: int,
    rate: float,
    repeat: int,
    sent: Sequence[Sent],
    receptions: Sequence[Reception],
    started: float,
    worker_restarts: int = 0,
) -> Point:
    first: dict[str, float] = {}
    for r in receptions:
        first.setdefault(r.event, r.at)
    promised = [s for s in sent if s.acknowledged]
    latencies = [first.get(s.event, math.inf) - s.due for s in promised]
    ingest = [s.answered - s.sent for s in promised]
    last_due = max((s.due for s in sent), default=started)
    return Point(
        system=system,
        workers=workers,
        rate=rate,
        repeat=repeat,
        sent=len(sent),
        acknowledged=len(promised),
        p50_ms=_ms(percentile(latencies, 0.50)),
        p99_ms=_ms(percentile(latencies, 0.99)),
        max_ms=_ms(percentile(latencies, 1.0)),
        ingest_p50_ms=_ms(percentile(ingest, 0.50)),
        ingest_p99_ms=_ms(percentile(ingest, 0.99)),
        sender_late_p99_ms=_ms(percentile([s.sent - s.due for s in sent], 0.99)),
        waiting_at_end=sum(first.get(s.event, math.inf) > last_due for s in promised),
        duplicates=len(receptions) - len(first),
        missing=sum(s.event not in first for s in promised),
        sender_retries=sum(s.attempts - 1 for s in sent),
        worker_restarts=worker_restarts,
        events=tuple(
            (
                i,
                round(s.due - started, 4),
                round(s.sent - started, 4),
                round(s.answered - started, 4),
                round(first[s.event] - started, 4) if s.event in first else None,
            )
            for i, s in enumerate(sent)
        ),
    )


def stream(
    system: System,
    *,
    workers: int,
    rate: float,
    seconds: float,
    repeat: int,
    seed: int,
    log_dir: Path,
) -> Point:
    awake = Awake()
    receiver = CountingReceiver(keep_alive=True).start()
    supervisor: Supervisor | None = None
    log_dir.mkdir(parents=True, exist_ok=True)
    try:
        system.setup(receiver.url, log_dir)
        supervisor = Supervisor(system)
        for i in range(workers):
            supervisor.start(f"worker-{i + 1}")
        # One for each delivery the workers can run at once, so that every worker has started
        # and has most likely delivered before the schedule does.
        warmups = [f"{WARMUP_PREFIX}{i}" for i in range(8 * workers)]
        send_events(system.ingest_url, system.source_secret, warmups)
        for warmup in warmups:
            if not receiver.wait_for_warmup(warmup, WARMUP_LIMIT_SECONDS):
                raise RuntimeError(f"a warm-up webhook did not arrive in {WARMUP_LIMIT_SECONDS}s")
        if not wait_for_idle(system, limit=WARMUP_LIMIT_SECONDS):
            raise RuntimeError("a warm-up webhook was never recorded as done")

        times = schedule(rate, seconds, f"{seed}/{rate:g}/{repeat}")
        started, sent = _send(system.ingest_url, system.source_secret, times)
        promised = {s.event for s in sent if s.acknowledged}
        deadline = started + seconds + ARRIVAL_LIMIT_SECONDS
        wait_until_all_arrived(receiver, promised, deadline=deadline)
        wait_until_quiet(system, receiver)
        supervisor.close()
        awake.check()
        return measure(
            system=system.name,
            workers=workers,
            rate=rate,
            repeat=repeat,
            sent=sent,
            receptions=receiver.snapshot(),
            started=started,
            worker_restarts=supervisor.unexpected_exits,
        )
    finally:
        if supervisor is not None:
            supervisor.close()
        receiver.close()
        system.teardown()


def calibrate(*, rate: float, seconds: float, repeat: int, seed: int) -> Point:
    """The same schedule, sent straight to the receiver."""
    awake = Awake()
    receiver = CountingReceiver(keep_alive=True).start()
    try:
        times = schedule(rate, seconds, f"{seed}/{rate:g}/{repeat}")
        started, sent = _send(receiver.url, signing.new_secret(), times)
        awake.check()
        return measure(
            system="calibration",
            workers=0,
            rate=rate,
            repeat=repeat,
            sent=sent,
            receptions=receiver.snapshot(),
            started=started,
        )
    finally:
        receiver.close()


def _send(url: str, secret: str, times: Sequence[float]) -> tuple[float, list[Sent]]:
    """Run the schedule from a process of its own, so that the sender and the receiver do not
    wait for each other's turn at one interpreter. Returns its start and what was sent."""
    context = multiprocessing.get_context("spawn")
    ours, theirs = context.Pipe(duplex=False)
    process = context.Process(target=_sender, args=(theirs, url, secret, list(times)))
    process.start()
    theirs.close()
    try:
        started, sent = ours.recv()
    except EOFError:
        raise RuntimeError("the sender process failed") from None
    finally:
        process.join()
        ours.close()
    return started, sent


def _sender(out: Connection, url: str, secret: str, times: Sequence[float]) -> None:
    turns = itertools.count()
    turn = threading.Lock()
    sent: list[Sent | None] = [None] * len(times)
    ready = threading.Barrier(SENDER_THREADS + 1)
    begin = threading.Event()
    started = 0.0

    def run() -> None:
        with httpx.Client(timeout=5.0) as client:
            ready.wait()
            begin.wait()
            while True:
                with turn:
                    i = next(turns)
                if i >= len(times):
                    return
                due = started + times[i]
                _sleep_until(due)
                at = time.monotonic()
                ack = send_one(client, url, secret, f"e{i}")
                sent[i] = Sent(ack.event, due, at, ack.at, ack.acknowledged, ack.attempts)

    with ThreadPoolExecutor(SENDER_THREADS) as pool:
        futures = [pool.submit(run) for _ in range(SENDER_THREADS)]
        ready.wait()  # every client is built before the schedule starts
        started = time.monotonic() + LEAD_SECONDS
        begin.set()
        for future in futures:
            future.result()
    out.send((started, sent))
    out.close()


def _sleep_until(moment: float) -> None:
    """Sleep in halves: a system may end one long sleep late by a share of its length."""
    while (left := moment - time.monotonic()) > 0:
        time.sleep(left / 2 if left > 0.002 else left)


def _ms(seconds: float | None) -> float | None:
    return None if seconds is None else round(seconds * 1000, 2)


def _across(values: Sequence[float | None]) -> str:
    """Median (lowest-highest) of one figure over the runs of a point."""
    known = [v for v in values if v is not None]
    if not known or len(known) < len(values):
        return "-"
    return f"{statistics.median(known):.1f} ({min(known):.1f}-{max(known):.1f})"


def summary(env: dict[str, Any], points: Sequence[Point]) -> str:
    m = env["machine"]
    versions = ", ".join(f"{k} {v}" for k, v in env["versions"].items())
    python = f"Python {m['python']} ({m['python_arch']}"
    python += ", under Rosetta 2)" if m["python_translated_by_rosetta"] else ")"
    lines = [
        f"Run on {env['date']} with `{env['command']}`.",
        "",
        f"System under test: {', '.join(dict.fromkeys(p.system for p in points)) or '-'}.",
        "",
        f"Machine: {m['cpu']}, {m['logical_cpus']} logical CPUs, {m['memory_gib']} GiB,"
        f" {m['os']}, {python}. Versions: {versions}.",
        "",
        f"Settings: {', '.join(f'{k} {v}' for k, v in env['settings'].items())}.",
        "",
        "- *Latency*: from the moment a webhook was due to be sent to its first arrival at the"
        " receiver, in ms. Each figure is the median of the runs (lowest-highest).",
        "- *Ingest*: from sending a webhook to ingest's answer, in ms.",
        "- *Sender late*: from the moment a webhook was due to the moment it was sent, in ms.",
        f"- *Fell behind*: runs that ended the sending with more than {BEHIND_SECONDS:g} s of"
        " webhooks waiting. Their latency grows with the length of the run.",
        "",
        "| Workers | A second | Runs | Latency p50 | Latency p99 | Latency max | Ingest p50"
        " | Ingest p99 | Sender late p99 | Fell behind | Duplicates | Missing | Not accepted"
        " | Worker restarts |",
        "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|",
    ]
    for workers, rate in sorted({(p.workers, p.rate) for p in points}):
        group = [p for p in points if (p.workers, p.rate) == (workers, rate)]
        lines.append(
            f"| {workers or '-'} | {rate:g} | {len(group)}"
            f" | {_across([p.p50_ms for p in group])}"
            f" | {_across([p.p99_ms for p in group])}"
            f" | {_across([p.max_ms for p in group])}"
            f" | {_across([p.ingest_p50_ms for p in group])}"
            f" | {_across([p.ingest_p99_ms for p in group])}"
            f" | {_across([p.sender_late_p99_ms for p in group])}"
            f" | {sum(p.fell_behind for p in group)}"
            f" | {sum(p.duplicates for p in group)} | {sum(p.missing for p in group)}"
            f" | {sum(p.sent - p.acknowledged for p in group)}"
            f" | {sum(p.worker_restarts for p in group)} |"
        )
    return "\n".join(lines) + "\n"


def write(out: Path, env: dict[str, Any], points: Sequence[Point]) -> str:
    out.mkdir(parents=True, exist_ok=True)
    (out / "results.json").write_text(dump(env, [asdict(p) for p in points]))
    text = summary(env, points)
    (out / "summary.md").write_text(text)
    return text


def main(argv: list[str] | None = None) -> int:
    from harness.__main__ import SYSTEMS

    parser = argparse.ArgumentParser(prog="python -m harness.latency", description=__doc__)
    target = parser.add_mutually_exclusive_group()
    target.add_argument("--system", choices=SYSTEMS, default="hookgate", help="default: hookgate")
    target.add_argument(
        "--calibrate",
        action="store_true",
        help="measure the harness alone: the sender posts straight to the receiver",
    )
    parser.add_argument(
        "--database-url",
        default=os.environ.get("HOOKGATE_HARNESS_DATABASE_URL"),
        help="PostgreSQL URL with CREATEDB (default: $HOOKGATE_HARNESS_DATABASE_URL)",
    )
    parser.add_argument(
        "--rates",
        type=float,
        nargs="+",
        default=list(RATES),
        help="webhooks a second, on average; default: 50 200",
    )
    parser.add_argument(
        "--workers",
        type=int,
        nargs="+",
        default=list(WORKER_COUNTS),
        help="worker counts to measure (not used by --calibrate); default: 1 4",
    )
    parser.add_argument("--seconds", type=float, default=SECONDS, help="sending time per run")
    parser.add_argument("--repeats", type=int, default=REPEATS, help="runs per point")
    parser.add_argument("--seed", type=int, default=SEED, help="seed of the sending times")
    parser.add_argument("--out", type=Path, help="default: results/latency-<UTC time>")
    args = parser.parse_args(argv)
    if not args.calibrate and not args.database_url:
        parser.error("no database: pass --database-url or set HOOKGATE_HARNESS_DATABASE_URL")
    if min(args.rates) <= 0 or args.seconds <= 0 or args.repeats < 1 or min(args.workers) < 1:
        parser.error("rates, seconds, repeats and workers must be above 0")

    stamp = datetime.now(UTC).strftime("%Y-%m-%dT%H%M%SZ")
    out = args.out or Path("results") / f"latency-{stamp}"
    command = ["python", "-m", "harness.latency", *(sys.argv[1:] if argv is None else argv)]
    shared: dict[str, Any] = {
        "rates": " ".join(f"{r:g}" for r in args.rates),
        "seconds": f"{args.seconds:g}",
        "repeats": args.repeats,
        "seed": args.seed,
        "sender_threads": SENDER_THREADS,
        "receiver_keep_alive": "yes",
    }
    runs = range(1, args.repeats + 1)
    points: list[Point] = []
    if args.calibrate:
        versions = {"harness": repo_version(), "httpx": httpx.__version__}
        settings = shared
        for rate, repeat in itertools.product(args.rates, runs):
            points.append(calibrate(rate=rate, seconds=args.seconds, repeat=repeat, seed=args.seed))
            _progress(points[-1])
    else:
        make_system = SYSTEMS[args.system]
        probe = make_system(args.database_url)
        if envs.app_dir(args.system).exists():
            envs.prepare(args.system)
        versions = probe.versions()
        settings = {"system": args.system, **probe.settings, **shared}
        settings["workers"] = " ".join(map(str, args.workers))
        for workers, rate, repeat in itertools.product(args.workers, args.rates, runs):
            points.append(
                stream(
                    make_system(args.database_url),
                    workers=workers,
                    rate=rate,
                    seconds=args.seconds,
                    repeat=repeat,
                    seed=args.seed,
                    log_dir=out / "logs" / f"workers{workers}-rate{rate:g}-run{repeat}",
                )
            )
            _progress(points[-1])
    env = report.environment(versions, command, settings)
    print(write(out, env, points))
    print(f"raw data: {out}", file=sys.stderr)
    return 0


def _progress(p: Point) -> None:
    print(
        f"{p.system}, {p.workers} worker(s), {p.rate:g} a second, run {p.repeat}:"
        f" p50 {p.p50_ms} ms, p99 {p.p99_ms} ms, waiting at the end {p.waiting_at_end},"
        f" duplicates {p.duplicates}, missing {p.missing}, worker restarts {p.worker_restarts}",
        file=sys.stderr,
        flush=True,
    )


if __name__ == "__main__":
    sys.exit(main())
