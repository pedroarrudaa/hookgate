"""Raw results and a summary, with the date, command, machine and versions they came from."""

from __future__ import annotations

import ctypes
import dataclasses
import json
import os
import platform
import re
import statistics
import subprocess
import sys
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from harness.scenarios import RunResult


def _sysctl(name: str) -> str:
    return subprocess.run(  # noqa: S603
        ["sysctl", "-n", name],  # noqa: S607
        capture_output=True,
        text=True,
        check=False,
    ).stdout.strip()


def _translated() -> bool:
    """True when this Python is an x86_64 build running under Rosetta 2 on Apple silicon,
    which slows everything it does; the report says so rather than hide it."""
    if sys.platform != "darwin":
        return False
    libc = ctypes.CDLL(None)
    value, size = ctypes.c_int(0), ctypes.c_size_t(ctypes.sizeof(ctypes.c_int))
    name = b"sysctl.proc_translated"
    if libc.sysctlbyname(name, ctypes.byref(value), ctypes.byref(size), None, 0) != 0:
        return False
    return value.value == 1


def machine() -> dict[str, Any]:
    cpu, memory_bytes = platform.processor() or "unknown", 0
    if sys.platform == "darwin":
        cpu = _sysctl("machdep.cpu.brand_string") or cpu
        memory_bytes = int(_sysctl("hw.memsize") or 0)
    elif Path("/proc/cpuinfo").exists():
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                cpu = line.split(":", 1)[1].strip()
                break
        for line in Path("/proc/meminfo").read_text().splitlines():
            if line.startswith("MemTotal"):
                memory_bytes = int(line.split()[1]) * 1024
                break
    return {
        "os": platform.platform(),
        "cpu": cpu,
        "python_arch": platform.machine(),
        "python_translated_by_rosetta": _translated(),
        "logical_cpus": os.cpu_count(),
        "memory_gib": round(memory_bytes / 2**30, 1),
        "python": platform.python_version(),
    }


def redact(argv: Sequence[str]) -> list[str]:
    """The command as run, without the password of any database URL in it, and without the
    output folder: a local path, which can carry the user's name, and no part of the run."""
    redacted: list[str] = []
    for arg in argv:
        if redacted and redacted[-1] == "--out":
            arg = "<out>"
        elif arg.startswith("--out="):
            arg = "--out=<out>"
        redacted.append(re.sub(r"(://[^:/@\s]+):[^@\s]+@", r"\1:***@", arg))
    return redacted


def environment(
    versions: dict[str, str], argv: Sequence[str], settings: dict[str, Any] | None = None
) -> dict[str, Any]:
    return {
        "date": datetime.now(UTC).isoformat(timespec="seconds"),
        "command": " ".join(redact(argv)),
        "machine": machine(),
        "versions": versions,
        "settings": settings or {},
    }


def _spread(values: list[float]) -> str:
    if not values:
        return "-"
    return f"{statistics.median(values):.1f} / {max(values):.1f}"


def _title(key: str) -> str:
    return key.replace("_", " ").capitalize()


def summary(env: dict[str, Any], results: Sequence[RunResult]) -> str:
    m = env["machine"]
    versions = ", ".join(f"{k} {v}" for k, v in env["versions"].items())
    python = f"Python {m['python']} ({m['python_arch']}"
    python += ", under Rosetta 2)" if m["python_translated_by_rosetta"] else ")"
    counts = list(dict.fromkeys(k for r in results for k in r.evidence))
    lines = [
        f"Run on {env['date']} with `{env['command']}`.",
        "",
        f"System under test: {', '.join(dict.fromkeys(r.system for r in results)) or '-'}.",
        "",
        f"Machine: {m['cpu']}, {m['logical_cpus']} logical CPUs, {m['memory_gib']} GiB,"
        f" {m['os']}, {python}. Versions: {versions}.",
        "",
        *(
            [f"Settings: {', '.join(f'{k} {v}' for k, v in env['settings'].items())}.", ""]
            if env.get("settings")
            else []
        ),
        "Measured from outside the system: the sender's acknowledgements and the requests the"
        " receiver counted.",
        "",
        "- *Sender retries*: requests to ingest beyond the first per event; the sender tries"
        " again on 5xx, 429 or no answer, with the same webhook id.",
        "- *Missing*: acknowledged events that never reached the receiver, with the state the"
        " system reports for them.",
        "- *Duplicates*: requests beyond the first for the same event.",
        "- *Recovery*: from the fault until every acknowledged event had arrived at least once.",
        "- *Longest wait*: the longest any acknowledged event waited between its"
        " acknowledgement and its first arrival. Unlike recovery, it does not grow with the time"
        " the sender is still sending after the fault.",
        "- *Settled*: from the fault until the last request of any kind, duplicates included.",
        "- *Fault lasted*: for faults with a duration: the pause, the partition, or PostgreSQL"
        " from the start of its shutdown until it accepted connections again.",
        "- *Worker restarts*: workers that exited on their own and were started again by the"
        " harness's supervisor, as systemd or Kubernetes would. A worker killed by the fault is"
        " not counted.",
        *(
            [
                "- The last columns are the system's own counts, read from its tables after each"
                " run and summed over the runs."
            ]
            if counts
            else []
        ),
        *(
            [
                "- *Results fenced out*: results the system refused because the worker reporting"
                " them had lost its lease."
            ]
            if "results_fenced_out" in counts
            else []
        ),
        "",
        "| Fault | Runs | Acknowledged | Sender retries | Missing"
        " | Duplicates (total / max in a run) | Recovery s (median / max)"
        " | Longest wait s (median / max) | Settled s (median / max)"
        " | Fault lasted s (median / max) | Worker restarts"
        + "".join(f" | {_title(k)}" for k in counts)
        + " |",
        "|---" * (11 + len(counts)) + "|",
    ]
    notes = []
    for fault in dict.fromkeys(r.fault for r in results):
        runs = [r for r in results if r.fault == fault]
        missing = sum(len(r.measures.missing) for r in runs)
        states: dict[str, int] = {}
        for r in runs:
            for state, n in r.missing_by_system_state.items():
                states[state] = states.get(state, 0) + n
        missing_text = str(missing)
        if states:
            missing_text += " (" + ", ".join(f"{n} {s}" for s, n in sorted(states.items())) + ")"
        dups = [r.measures.duplicates for r in runs]
        recovery = [
            r.measures.recovery_seconds for r in runs if r.measures.recovery_seconds is not None
        ]
        waits = [
            r.measures.longest_wait_seconds
            for r in runs
            if r.measures.longest_wait_seconds is not None
        ]
        settled = [r.settled_seconds for r in runs if r.settled_seconds is not None]
        lasted = [r.fault_seconds for r in runs if r.fault_seconds is not None]
        lines.append(
            f"| {fault} | {len(runs)} | {sum(r.measures.acknowledged for r in runs)}"
            f" | {sum(r.measures.sender_retries for r in runs)}"
            f" | {missing_text} | {sum(dups)} / {max(dups)} | {_spread(recovery)}"
            f" | {_spread(waits)} | {_spread(settled)} | {_spread(lasted)}"
            f" | {sum(r.worker_restarts for r in runs)}"
            + "".join(f" | {sum(r.evidence.get(k, 0) for r in runs)}" for k in counts)
            + " |"
        )
        cut = [r.commits_cut for r in runs if r.commits_cut is not None]
        if cut:
            notes.append(
                f"{fault}: {sum(cut)} connections were cut right after a commit"
                f" ({min(cut)} to {max(cut)} a run)."
            )
    if notes:
        lines += ["", *notes]
    return "\n".join(lines) + "\n"


def write(out: Path, env: dict[str, Any], results: Sequence[RunResult]) -> str:
    out.mkdir(parents=True, exist_ok=True)
    raw = {"environment": env, "runs": [dataclasses.asdict(r) for r in results]}
    (out / "results.json").write_text(json.dumps(raw, indent=2) + "\n")
    text = summary(env, results)
    (out / "summary.md").write_text(text)
    return text
