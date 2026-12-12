"""``python -m harness``: run fault scenarios against a system and write the results.

The database URL needs the right to create databases: each run gets a fresh one and drops it
afterwards. Systems other than hookgate run in their own Python environment, built on first use
(or ahead of time with ``--prepare``).
"""

from __future__ import annotations

import argparse
import os
import sys
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

from harness import envs, report, scenarios
from harness.systems import System
from harness.systems.absurd import AbsurdSystem
from harness.systems.dbos import DBOSSystem
from harness.systems.hatchet import HatchetSystem
from harness.systems.hookgate import HookgateSystem
from harness.systems.procrastinate import ProcrastinateSystem

SYSTEMS: dict[str, Callable[[str], System]] = {
    "hookgate": HookgateSystem,
    "procrastinate": ProcrastinateSystem,
    "dbos": DBOSSystem,
    "absurd": AbsurdSystem,
    "hatchet": HatchetSystem,
}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m harness", description=__doc__)
    parser.add_argument("--system", choices=SYSTEMS, default="hookgate", help="default: hookgate")
    parser.add_argument(
        "--prepare",
        action="store_true",
        help="only build the system's Python environment, then exit",
    )
    parser.add_argument(
        "--database-url",
        default=os.environ.get("HOOKGATE_HARNESS_DATABASE_URL"),
        help="PostgreSQL URL with CREATEDB (default: $HOOKGATE_HARNESS_DATABASE_URL)",
    )
    parser.add_argument(
        "--fault", action="append", choices=scenarios.FAULTS, help="repeat; default: all"
    )
    parser.add_argument("--runs", type=int, default=5, help="runs per fault, one seed each")
    parser.add_argument("--events", type=int, default=200, help="webhooks per run")
    parser.add_argument("--seed", type=int, default=1, help="seed of the first run")
    parser.add_argument(
        "--rate",
        type=float,
        default=scenarios.SEND_RATE,
        help="webhooks a second the sender keeps to; 0 sends each one as soon as ingest has"
        " answered the one before (how the cycle 2 results were measured)",
    )
    parser.add_argument(
        "--postgres-container",
        default=os.environ.get("HOOKGATE_HARNESS_POSTGRES_CONTAINER"),
        help="Docker container of the PostgreSQL server, for restart-postgres; it is stopped"
        " and started, so use a server kept for testing"
        " (default: $HOOKGATE_HARNESS_POSTGRES_CONTAINER)",
    )
    parser.add_argument(
        "--postgres-down-seconds",
        type=float,
        default=scenarios.POSTGRES_DOWN_SECONDS,
        help="how long restart-postgres keeps the server down before starting it again",
    )
    parser.add_argument(
        "--partition-seconds",
        type=float,
        default=scenarios.PARTITION_SECONDS,
        help="how long the partition fault lasts",
    )
    parser.add_argument("--out", type=Path, help="default: results/<UTC date and time>")
    args = parser.parse_args(argv)
    if args.prepare:
        if envs.app_dir(args.system).exists():
            print(envs.prepare(args.system))
        return 0
    if not args.database_url:
        parser.error("no database: pass --database-url or set HOOKGATE_HARNESS_DATABASE_URL")
    faults = args.fault or list(scenarios.FAULTS)
    if "restart-postgres" in faults and not args.postgres_container:
        parser.error(
            "restart-postgres needs --postgres-container (or leave it out with --fault ...)"
        )

    out = args.out or Path("results") / datetime.now(UTC).strftime("%Y-%m-%dT%H%M%SZ")
    command = ["python", "-m", "harness", *(sys.argv[1:] if argv is None else argv)]
    make_system = SYSTEMS[args.system]
    probe = make_system(args.database_url)
    if envs.app_dir(args.system).exists():
        envs.prepare(args.system)
    settings = {
        "system": args.system,
        **probe.settings,
        "events": args.events,
        "rate": args.rate,
        "pause_seconds": probe.lease_seconds + scenarios.PAUSE_PAST_LEASE_SECONDS,
        "partition_seconds": args.partition_seconds,
        "postgres_down_seconds": args.postgres_down_seconds,
        "postgres_container": args.postgres_container or "-",
    }
    env = report.environment(probe.versions(), command, settings)
    results = []
    for fault in faults:
        for seed in range(args.seed, args.seed + args.runs):
            print(f"{fault}, seed {seed} ...", file=sys.stderr, flush=True)
            result = scenarios.run(
                make_system(args.database_url),
                fault=fault,
                seed=seed,
                events=args.events,
                log_dir=out / "logs" / f"{fault}-seed{seed}",
                partition_seconds=args.partition_seconds,
                postgres_container=args.postgres_container,
                postgres_down_seconds=args.postgres_down_seconds,
                rate=args.rate or None,
            )
            m = result.measures
            print(
                f"  acknowledged {m.acknowledged}, sender retries {m.sender_retries},"
                f" missing {len(m.missing)}, duplicates {m.duplicates},"
                f" recovery {m.recovery_seconds}, worker restarts {result.worker_restarts}",
                file=sys.stderr,
                flush=True,
            )
            results.append(result)

    print(report.write(out, env, results))
    print(f"raw data and logs: {out}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
