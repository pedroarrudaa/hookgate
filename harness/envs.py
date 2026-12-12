"""Each system's own Python environment.

The code a system runs under the harness (its ingest app and its worker) lives in
``harness/apps/<system>/``, with the system's packages pinned in ``requirements.txt``. It runs
in a virtual environment of its own, so the harness never imports a system it measures and
hookgate never depends on one. The environment is built once, and again whenever the pinned
requirements change.
"""

from __future__ import annotations

import hashlib
import subprocess
import sys
from pathlib import Path

APPS = Path(__file__).resolve().parent / "apps"


def app_dir(system: str) -> Path:
    return APPS / system


def python(system: str) -> Path:
    return app_dir(system) / ".venv" / "bin" / "python"


def _digest(system: str) -> str:
    return hashlib.sha256((app_dir(system) / "requirements.txt").read_bytes()).hexdigest()


def ready(system: str) -> bool:
    stamp = app_dir(system) / ".venv" / "requirements.sha256"
    return stamp.exists() and stamp.read_text().strip() == _digest(system)


def prepare(system: str) -> Path:
    """Build the system's environment if it is missing or out of date; return its Python."""
    if ready(system):
        return python(system)
    venv = app_dir(system) / ".venv"
    print(f"preparing the {system} environment in {venv} ...", file=sys.stderr, flush=True)
    subprocess.run([sys.executable, "-m", "venv", "--clear", str(venv)], check=True)  # noqa: S603
    subprocess.run(  # noqa: S603
        [str(python(system)), "-m", "pip", "install", "--quiet", "--upgrade", "pip"], check=True
    )
    subprocess.run(  # noqa: S603
        [
            str(python(system)),
            "-m",
            "pip",
            "install",
            "--quiet",
            "-r",
            str(app_dir(system) / "requirements.txt"),
        ],
        check=True,
    )
    (venv / "requirements.sha256").write_text(_digest(system) + "\n")
    return python(system)


def package_version(system: str, package: str) -> str:
    return subprocess.run(  # noqa: S603
        [
            str(python(system)),
            "-c",
            f"import importlib.metadata as m; print(m.version({package!r}))",
        ],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
