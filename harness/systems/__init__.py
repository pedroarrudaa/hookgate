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

    @property
    def ingest_url(self) -> str: ...

    @property
    def source_secret(self) -> str: ...

    def setup(self, receiver_url: str, log_dir: Path) -> None: ...

    def start_worker(self) -> Process: ...

    def stop_worker(self, proc: Process) -> None: ...

    def diagnose(self, events: Sequence[str]) -> dict[str, str]:
        """The system's own view of events the receiver never got. Diagnostic only: the
        measures never depend on it."""
        ...

    def evidence(self) -> dict[str, int]:
        """System-specific counts worth reporting next to the measures."""
        ...

    def versions(self) -> dict[str, str]: ...

    def teardown(self) -> None: ...
