"""Keeps workers running, as systemd or Kubernetes would.

Some systems are built to exit when they lose their database and to be restarted by whatever
runs them. Measuring them without a supervisor would count that design as a failure. The
supervisor restarts any worker that exits on its own, under the same name (a system that
recovers a worker's work by its identity sees the same worker come back), after a short
pause, and counts each such restart. A worker the harness kills on purpose is restarted at
once and not counted.
"""

from __future__ import annotations

import signal
import threading
import time

from harness.systems import Process, System
from harness.systems.base import signal_group

RESTART_DELAY_SECONDS = 0.5


class Supervisor:
    def __init__(self, system: System) -> None:
        self._system = system
        self._workers: dict[str, Process] = {}
        self._lock = threading.Lock()
        self._closing = threading.Event()
        self.unexpected_exits = 0
        self._thread = threading.Thread(target=self._watch, daemon=True)
        self._thread.start()

    def start(self, name: str) -> Process:
        with self._lock:
            proc = self._workers[name] = self._system.start_worker(name)
        return proc

    def process(self, name: str) -> Process:
        with self._lock:
            return self._workers[name]

    def kill(self, name: str) -> float:
        """SIGKILL the worker and start it again at once; returns when it died."""
        with self._lock:
            proc = self._workers[name]
            signal_group(proc, signal.SIGKILL)
            proc.wait()
            died = time.monotonic()
            self._workers[name] = self._system.start_worker(name)
        return died

    def close(self) -> None:
        """Stop watching and stop every worker gracefully. Safe to call twice."""
        self._closing.set()
        self._thread.join()
        with self._lock:
            workers = list(self._workers.values())
            self._workers.clear()
        for proc in workers:
            self._system.stop_worker(proc)

    def _watch(self) -> None:
        exited_at: dict[str, float] = {}
        while not self._closing.wait(0.05):
            with self._lock:
                for name, proc in list(self._workers.items()):
                    if proc.poll() is None:
                        continue
                    now = time.monotonic()
                    exited_at.setdefault(name, now)
                    if now - exited_at[name] >= RESTART_DELAY_SECONDS:
                        del exited_at[name]
                        self.unexpected_exits += 1
                        self._workers[name] = self._system.start_worker(name)
