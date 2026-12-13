"""``python -m harness.throughput``: how fast a system drains a backlog, by number of workers.

Each point is one drain on a fresh database (ADR-0005):

1. ingest starts; one worker delivers a warm-up webhook and is stopped;
2. with no worker running, ingest accepts the backlog, sent by 8 threads;
3. ``n`` workers start at once, and the receiver records when each event first arrives;
4. once every acknowledged event has arrived, the system has no work left and the receiver has
   been quiet for a moment, the point ends.

Throughput is the number of events between the 10th and the 90th percentile of first arrivals,
divided by the time between them, so the workers' start-up and the last stragglers are left
out. ``--calibrate`` measures the instrument instead: client processes post straight to the
receiver as fast as it answers, one client in place of each worker.
"""

from __future__ import annotations

import argparse
import json
import multiprocessing
import os
import statistics
import sys
import threading
import time
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx

from harness import envs, report
from harness.receiver import WARMUP_PREFIX, CountingReceiver, Reception
from harness.supervisor import Supervisor
from harness.systems import System
from harness.systems.base import repo_version
from harness.workload import Ack, send_events

BACKLOG = 5000
WORKER_COUNTS = (1, 2, 4, 8)
REPEATS = 5
FILL_THREADS = 8
CLIENT_THREADS = 8  # a calibration client posts like a worker running 8 deliveries at once
LOW, HIGH = 0.10, 0.90  # throughput is read between these quantiles of first arrivals
WARMUP_LIMIT_SECONDS = 60.0
DRAIN_LIMIT_SECONDS = 600.0
QUIET_SECONDS = 2.0
QUIET_LIMIT_SECONDS = 60.0
SLEPT_AFTER_SECONDS = 2.0  # wall clock ahead of the monotonic one by more than this: it slept


class MachineSlept(RuntimeError):
    """The machine slept during a point, so its timings are not a measurement."""


class _Awake:
    """Notices the machine sleeping. The monotonic clock, which every timing here uses, stops
    while the machine sleeps (``mach_absolute_time`` on macOS, ``CLOCK_MONOTONIC`` on Linux);
    the wall clock does not. A laptop that sleeps mid-drain still gives plausible numbers."""

    def __init__(self) -> None:
        self._wall, self._monotonic = time.time(), time.monotonic()

    def check(self) -> None:
        slept = (time.time() - self._wall) - (time.monotonic() - self._monotonic)
        if slept > SLEPT_AFTER_SECONDS:
            raise MachineSlept(
                f"the machine slept for about {slept:.0f} s during the point;"
                " measure again with it awake (on a Mac: plugged in, lid open, caffeinate)"
            )


@dataclass(frozen=True)
class Point:
    system: str
    workers: int  # for the calibration: client processes
    repeat: int
    backlog: int
    acknowledged: int
    per_second: float | None  # first arrivals a second between the LOW and HIGH quantiles
    first_arrival_seconds: float | None  # from the workers' start
    last_arrival_seconds: float | None  # from the workers' start: every event has arrived once
    duplicates: int
    missing: int
    worker_restarts: int = 0
    fill_seconds: float | None = None  # ingest accepting the backlog, with no worker running
    # Every request the receiver got, as (event number, seconds since the workers' start).
    arrivals: tuple[tuple[int, float], ...] = ()


def measure(
    *,
    system: str,
    workers: int,
    repeat: int,
    backlog: int,
    acknowledged: set[str],
    receptions: Sequence[Reception],
    started: float,
    worker_restarts: int = 0,
    fill_seconds: float | None = None,
) -> Point:
    first: dict[str, float] = {}
    duplicates = 0
    for r in receptions:
        if r.event in first:
            duplicates += 1
        else:
            first[r.event] = r.at
    times = sorted(first[e] for e in acknowledged if e in first)
    per_second = None
    if len(times) >= 10:
        lo, hi = round(LOW * (len(times) - 1)), round(HIGH * (len(times) - 1))
        if times[hi] > times[lo]:
            per_second = round((hi - lo) / (times[hi] - times[lo]), 1)
    return Point(
        system=system,
        workers=workers,
        repeat=repeat,
        backlog=backlog,
        acknowledged=len(acknowledged),
        per_second=per_second,
        first_arrival_seconds=_ms(times[0] - started) if times else None,
        last_arrival_seconds=_ms(times[-1] - started) if times else None,
        duplicates=duplicates,
        missing=len(acknowledged - first.keys()),
        worker_restarts=worker_restarts,
        fill_seconds=None if fill_seconds is None else _ms(fill_seconds),
        arrivals=tuple((_number(r.event), _ms(r.at - started)) for r in receptions),
    )


def drain(system: System, *, workers: int, repeat: int, backlog: int, log_dir: Path) -> Point:
    awake = _Awake()
    receiver = CountingReceiver(keep_alive=True).start()
    supervisor: Supervisor | None = None
    log_dir.mkdir(parents=True, exist_ok=True)
    try:
        system.setup(receiver.url, log_dir)
        warmup = f"{WARMUP_PREFIX}w{workers}-r{repeat}"
        first = system.start_worker("warmup")
        send_events(system.ingest_url, system.source_secret, [warmup])
        if not receiver.wait_for_warmup(warmup, WARMUP_LIMIT_SECONDS):
            raise RuntimeError(f"the warm-up webhook did not arrive in {WARMUP_LIMIT_SECONDS}s")
        # Stopped as soon as the request arrives, the worker may not have recorded it done yet,
        # and its work would wait for a worker of the same name that never comes back.
        if not _wait_for_idle(system, limit=WARMUP_LIMIT_SECONDS):
            raise RuntimeError("the warm-up webhook was never recorded as done")
        system.stop_worker(first)

        ids = [f"w{workers}-r{repeat}-e{i}" for i in range(backlog)]
        filling = time.monotonic()
        acks = _fill(system, ids)
        fill_seconds = time.monotonic() - filling
        acknowledged = {a.event for a in acks if a.acknowledged}
        if receiver.snapshot():
            raise RuntimeError("an event arrived while no worker was running")

        supervisor = Supervisor(system)
        started = time.monotonic()
        for i in range(workers):
            supervisor.start(f"worker-{i + 1}")
        _wait_until_all_arrived(receiver, acknowledged, deadline=started + DRAIN_LIMIT_SECONDS)
        _wait_until_quiet(system, receiver)
        supervisor.close()
        awake.check()
        return measure(
            system=system.name,
            workers=workers,
            repeat=repeat,
            backlog=backlog,
            acknowledged=acknowledged,
            receptions=receiver.snapshot(),
            started=started,
            worker_restarts=supervisor.unexpected_exits,
            fill_seconds=fill_seconds,
        )
    finally:
        if supervisor is not None:
            supervisor.close()
        receiver.close()
        system.teardown()


def calibrate(*, clients: int, repeat: int, requests: int) -> Point:
    """``clients`` processes of 8 threads post ``requests`` in all straight to the receiver."""
    awake = _Awake()
    receiver = CountingReceiver(keep_alive=True).start()
    try:
        ids = [f"c{clients}-r{repeat}-e{i}" for i in range(requests)]
        context = multiprocessing.get_context("spawn")
        processes = [
            context.Process(target=_post_all, args=(receiver.url, ids[c::clients]))
            for c in range(clients)
        ]
        started = time.monotonic()
        for p in processes:
            p.start()
        for p in processes:
            p.join()
        if any(p.exitcode != 0 for p in processes):
            raise RuntimeError("a calibration client failed")
        awake.check()
        return measure(
            system="calibration",
            workers=clients,
            repeat=repeat,
            backlog=requests,
            acknowledged=set(ids),
            receptions=receiver.snapshot(),
            started=started,
        )
    finally:
        receiver.close()


def _post_all(url: str, ids: Sequence[str]) -> None:
    limits = httpx.Limits(max_connections=CLIENT_THREADS, max_keepalive_connections=CLIENT_THREADS)
    with (
        httpx.Client(timeout=5.0, limits=limits) as client,
        ThreadPoolExecutor(CLIENT_THREADS) as pool,
    ):

        def post(share: Sequence[str]) -> None:
            for event in share:
                body = json.dumps({"id": event}).encode()
                client.post(url, content=body, headers={"content-type": "application/json"})

        for future in [pool.submit(post, ids[t::CLIENT_THREADS]) for t in range(CLIENT_THREADS)]:
            future.result()


def _fill(system: System, ids: Sequence[str]) -> list[Ack]:
    acks: list[Ack] = []
    lock = threading.Lock()

    def send(share: Sequence[str]) -> None:
        sent = send_events(system.ingest_url, system.source_secret, share)
        with lock:
            acks.extend(sent)

    with ThreadPoolExecutor(FILL_THREADS) as pool:
        for future in [pool.submit(send, ids[t::FILL_THREADS]) for t in range(FILL_THREADS)]:
            future.result()
    return acks


def _wait_until_all_arrived(
    receiver: CountingReceiver, acknowledged: set[str], *, deadline: float
) -> None:
    while time.monotonic() < deadline:
        if acknowledged <= {r.event for r in receiver.snapshot()}:
            return
        time.sleep(0.05)


def _wait_until_quiet(system: System, receiver: CountingReceiver) -> None:
    """Wait for late duplicates: until the system is idle and the receiver quiet a moment."""
    deadline = time.monotonic() + QUIET_LIMIT_SECONDS
    while time.monotonic() < deadline:
        receptions = receiver.snapshot()
        last = receptions[-1].at if receptions else 0.0
        if time.monotonic() - last > QUIET_SECONDS and system.idle():
            return
        time.sleep(0.2)


def _wait_for_idle(system: System, *, limit: float) -> bool:
    deadline = time.monotonic() + limit
    while time.monotonic() < deadline:
        if system.idle():
            return True
        time.sleep(0.05)
    return False


def _number(event: str) -> int:
    try:
        return int(event.rsplit("-e", 1)[1])
    except (IndexError, ValueError):
        return -1


def _ms(seconds: float) -> float:
    return round(seconds, 3)


def summary(env: dict[str, Any], points: Sequence[Point]) -> str:
    m = env["machine"]
    versions = ", ".join(f"{k} {v}" for k, v in env["versions"].items())
    python = f"Python {m['python']} ({m['python_arch']}"
    python += ", under Rosetta 2)" if m["python_translated_by_rosetta"] else ")"
    calibration = all(p.system == "calibration" for p in points)
    unit = "Clients" if calibration else "Workers"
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
        "- *A second*: events whose first arrival fell between the 10th and the 90th percentile"
        " of first arrivals, divided by the time between those two arrivals.",
        "- *First* and *last arrival*: from the moment the workers were started.",
        "- *Duplicates*: requests beyond the first for the same event.",
        "",
        f"| {unit} | Runs | A second (median / min / max) | First arrival s (median)"
        " | Last arrival s (median / max) | Duplicates | Missing | Worker restarts |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for n in sorted({p.workers for p in points}):
        group = [p for p in points if p.workers == n]
        rates = [p.per_second for p in group if p.per_second is not None]
        firsts = [p.first_arrival_seconds for p in group if p.first_arrival_seconds is not None]
        lasts = [p.last_arrival_seconds for p in group if p.last_arrival_seconds is not None]
        rate = (
            f"{statistics.median(rates):.0f} / {min(rates):.0f} / {max(rates):.0f}"
            if rates
            else "-"
        )
        first = f"{statistics.median(firsts):.2f}" if firsts else "-"
        last = f"{statistics.median(lasts):.1f} / {max(lasts):.1f}" if lasts else "-"
        lines.append(
            f"| {n} | {len(group)} | {rate} | {first} | {last}"
            f" | {sum(p.duplicates for p in group)} | {sum(p.missing for p in group)}"
            f" | {sum(p.worker_restarts for p in group)} |"
        )
    return "\n".join(lines) + "\n"


def dump(env: dict[str, Any], points: Sequence[dict[str, Any]]) -> str:
    """The raw data as JSON, one point to a line: a point holds thousands of arrivals."""
    lines = ",\n".join(json.dumps(p, separators=(",", ":")) for p in points)
    return f'{{"environment": {json.dumps(env, indent=1)},\n"points": [\n{lines}\n]}}\n'


def write(out: Path, env: dict[str, Any], points: Sequence[Point]) -> str:
    out.mkdir(parents=True, exist_ok=True)
    (out / "results.json").write_text(dump(env, [asdict(p) for p in points]))
    text = summary(env, points)
    (out / "summary.md").write_text(text)
    return text


def main(argv: list[str] | None = None) -> int:
    from harness.__main__ import SYSTEMS

    parser = argparse.ArgumentParser(prog="python -m harness.throughput", description=__doc__)
    target = parser.add_mutually_exclusive_group()
    target.add_argument("--system", choices=SYSTEMS, default="hookgate", help="default: hookgate")
    target.add_argument(
        "--calibrate",
        action="store_true",
        help="measure the harness alone: client processes post straight to the receiver",
    )
    parser.add_argument(
        "--database-url",
        default=os.environ.get("HOOKGATE_HARNESS_DATABASE_URL"),
        help="PostgreSQL URL with CREATEDB (default: $HOOKGATE_HARNESS_DATABASE_URL)",
    )
    parser.add_argument(
        "--workers",
        type=int,
        nargs="+",
        default=list(WORKER_COUNTS),
        help="worker counts to measure (clients, with --calibrate); default: 1 2 4 8",
    )
    parser.add_argument("--backlog", type=int, default=BACKLOG, help="webhooks per drain")
    parser.add_argument("--repeats", type=int, default=REPEATS, help="drains per worker count")
    parser.add_argument("--out", type=Path, help="default: results/throughput-<UTC time>")
    args = parser.parse_args(argv)
    if not args.calibrate and not args.database_url:
        parser.error("no database: pass --database-url or set HOOKGATE_HARNESS_DATABASE_URL")

    stamp = datetime.now(UTC).strftime("%Y-%m-%dT%H%M%SZ")
    out = args.out or Path("results") / f"throughput-{stamp}"
    command = ["python", "-m", "harness.throughput", *(sys.argv[1:] if argv is None else argv)]
    shared = {
        "backlog": args.backlog,
        "workers": " ".join(map(str, args.workers)),
        "repeats": args.repeats,
        "receiver_keep_alive": "yes",
    }
    points: list[Point] = []
    if args.calibrate:
        versions = {"harness": repo_version(), "httpx": httpx.__version__}
        settings: dict[str, Any] = {"client_threads": CLIENT_THREADS, **shared}
        for n in args.workers:
            for repeat in range(1, args.repeats + 1):
                points.append(calibrate(clients=n, repeat=repeat, requests=args.backlog))
                _progress(points[-1])
    else:
        make_system = SYSTEMS[args.system]
        probe = make_system(args.database_url)
        if envs.app_dir(args.system).exists():
            envs.prepare(args.system)
        versions = probe.versions()
        settings = {"system": args.system, **probe.settings, "fill_threads": FILL_THREADS}
        settings.update(shared)
        for n in args.workers:
            for repeat in range(1, args.repeats + 1):
                points.append(
                    drain(
                        make_system(args.database_url),
                        workers=n,
                        repeat=repeat,
                        backlog=args.backlog,
                        log_dir=out / "logs" / f"workers{n}-run{repeat}",
                    )
                )
                _progress(points[-1])
    env = report.environment(versions, command, settings)
    print(write(out, env, points))
    print(f"raw data: {out}", file=sys.stderr)
    return 0


def _progress(p: Point) -> None:
    print(
        f"{p.system}, {p.workers} worker(s), run {p.repeat}: {p.per_second} a second,"
        f" last arrival {p.last_arrival_seconds} s, duplicates {p.duplicates},"
        f" missing {p.missing}, worker restarts {p.worker_restarts}",
        file=sys.stderr,
        flush=True,
    )


if __name__ == "__main__":
    sys.exit(main())
