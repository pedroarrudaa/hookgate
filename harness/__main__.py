"""``python -m harness``: run fault scenarios against a system and write the results.

The database URL needs the right to create databases: each run gets a fresh one and drops it
afterwards.
"""

from __future__ import annotations

import argparse
import os
import sys
from datetime import UTC, datetime
from pathlib import Path

from harness import report, scenarios
from harness.systems.hookgate import HookgateSystem


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m harness", description=__doc__)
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
    parser.add_argument("--out", type=Path, help="default: results/<UTC date and time>")
    args = parser.parse_args(argv)
    if not args.database_url:
        parser.error("no database: pass --database-url or set HOOKGATE_HARNESS_DATABASE_URL")

    out = args.out or Path("results") / datetime.now(UTC).strftime("%Y-%m-%dT%H%M%SZ")
    command = ["python", "-m", "harness", *(sys.argv[1:] if argv is None else argv)]
    env = report.environment(HookgateSystem(args.database_url).versions(), command)
    results = []
    for fault in args.fault or list(scenarios.FAULTS):
        for seed in range(args.seed, args.seed + args.runs):
            print(f"{fault}, seed {seed} ...", file=sys.stderr, flush=True)
            result = scenarios.run(
                HookgateSystem(args.database_url),
                fault=fault,
                seed=seed,
                events=args.events,
                log_dir=out / "logs" / f"{fault}-seed{seed}",
            )
            m = result.measures
            print(
                f"  acknowledged {m.acknowledged}, missing {len(m.missing)},"
                f" duplicates {m.duplicates}, recovery {m.recovery_seconds}",
                file=sys.stderr,
                flush=True,
            )
            results.append(result)

    print(report.write(out, env, results))
    print(f"raw data and logs: {out}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
