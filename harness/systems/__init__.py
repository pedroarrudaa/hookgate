"""Adapters: how the harness sets up, starts and inspects each system under test."""

from __future__ import annotations

import subprocess
from collections.abc import Sequence
from pathlib import Path
from typing import Protocol

Process = subprocess.Popen[bytes]


class System(Protocol):
    name: str
    lease_seconds: float  # how long a crashed worker's work stays claimed
    settings: dict[str, float | str]  # the system's configuration under test, for the report

    @property
    def ingest_url(self) -> str: ...

    @property
    def source_secret(self) -> str: ...

    @property
    def database_server(self) -> tuple[str, int]:
        """Host and port of the PostgreSQL server the system uses."""
        ...

    def setup(
        self, receiver_url: str, log_dir: Path, *, database: tuple[str, int] | None = None
    ) -> None:
        """Create a fresh database and start ingest. With ``database``, the system's processes
        reach PostgreSQL through that address (a proxy) instead of ``database_server``."""
        ...

    def start_worker(self, name: str) -> Process:
        """Start a worker. ``name`` is stable: a worker restarted after a crash gets the same
        one, which matters to systems that recover a worker's work by its identity."""
        ...

    def stop_worker(self, proc: Process) -> None: ...

    def diagnose(self, events: Sequence[str]) -> dict[str, str]:
        """The system's own view of events the receiver never got. Diagnostic only: the
        measures never depend on it."""
        ...

    def idle(self) -> bool:
        """True when the system has no work left: nothing waiting for an attempt or a retry.
        Used only to decide when to stop watching; False when the system cannot be asked."""
        ...

    def evidence(self) -> dict[str, int]:
        """System-specific counts worth reporting next to the measures."""
        ...

    def versions(self) -> dict[str, str]: ...

    def teardown(self) -> None: ...
