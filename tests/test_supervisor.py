"""The supervisor: workers that exit on their own come back under the same name and are counted;
a worker the harness kills is replaced at once and not counted."""

import subprocess
import time
from collections import Counter
from collections.abc import Callable

from harness.supervisor import RESTART_DELAY_SECONDS, Supervisor
from harness.systems import Process


class _Sleepers:
    """Just enough of a system: each worker is a ``sleep``; ``short`` names exit at once the
    first time they start."""

    def __init__(self, short: set[str] | None = None) -> None:
        self.short = short or set()
        self.started: Counter[str] = Counter()
        self.stopped: list[Process] = []
        self.processes: list[Process] = []

    def start_worker(self, name: str) -> Process:
        self.started[name] += 1
        seconds = "0" if name in self.short and self.started[name] == 1 else "30"
        proc = subprocess.Popen(["sleep", seconds], start_new_session=True)  # noqa: S603, S607
        self.processes.append(proc)
        return proc

    def stop_worker(self, proc: Process) -> None:
        proc.terminate()
        proc.wait()
        self.stopped.append(proc)


def _wait_for(condition: Callable[[], bool], timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while not condition() and time.monotonic() < deadline:
        time.sleep(0.02)


def test_a_worker_that_exits_on_its_own_is_restarted_under_the_same_name() -> None:
    system = _Sleepers(short={"w"})
    supervisor = Supervisor(system)  # type: ignore[arg-type]
    try:
        first = supervisor.start("w")
        exited = time.monotonic()
        _wait_for(lambda: system.started["w"] == 2)
        assert system.started["w"] == 2
        assert time.monotonic() - exited >= RESTART_DELAY_SECONDS - 0.05
        assert supervisor.unexpected_exits == 1
        assert supervisor.process("w") is not first
        assert supervisor.process("w").poll() is None
    finally:
        supervisor.close()


def test_kill_replaces_the_worker_at_once_and_is_not_counted() -> None:
    system = _Sleepers()
    supervisor = Supervisor(system)  # type: ignore[arg-type]
    try:
        victim = supervisor.start("w")
        died = supervisor.kill("w")
        assert victim.returncode == -9
        assert died <= time.monotonic()
        assert system.started["w"] == 2
        time.sleep(RESTART_DELAY_SECONDS + 0.2)
        assert supervisor.unexpected_exits == 0
        assert system.started["w"] == 2
    finally:
        supervisor.close()


def test_close_stops_every_worker_and_can_be_called_again() -> None:
    system = _Sleepers()
    supervisor = Supervisor(system)  # type: ignore[arg-type]
    supervisor.start("a")
    supervisor.start("b")
    supervisor.close()
    supervisor.close()
    assert len(system.stopped) == 2
    assert all(p.poll() is not None for p in system.processes)
