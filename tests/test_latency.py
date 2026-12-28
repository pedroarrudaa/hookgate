"""The latency measurement: the schedule, how a stream is read, the sender keeping its times
when answers are slow, the calibration, and a whole stream against real hookgate processes."""

import itertools
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from harness import latency
from harness.latency import Sent
from harness.receiver import Reception
from harness.systems.hookgate import HookgateSystem


def _sent(n: int, *, gap: float = 0.1, start: float = 100.0) -> list[Sent]:
    """``n`` webhooks due ``gap`` apart, each sent 1 ms late and answered 4 ms after that."""
    dues = [start + i * gap for i in range(n)]
    return [Sent(f"e{i}", d, d + 0.001, d + 0.005, True, 1) for i, d in enumerate(dues)]


def _measure(sent: list[Sent], receptions: list[Reception], rate: float = 10.0) -> latency.Point:
    return latency.measure(
        system="s",
        workers=1,
        rate=rate,
        repeat=1,
        sent=sent,
        receptions=receptions,
        started=100.0,
    )


def test_a_schedule_is_fixed_by_its_seed_and_spread_over_the_whole_time() -> None:
    times = latency.schedule(50, 20, "1/50/1")
    assert len(times) == 1000
    assert times == sorted(times)
    assert times[0] >= 0 and times[-1] <= 20
    assert times == latency.schedule(50, 20, "1/50/1")
    assert times != latency.schedule(50, 20, "1/50/2")
    halves = sum(t < 10 for t in times)
    assert 400 < halves < 600
    gaps = {round(b - a, 4) for a, b in itertools.pairwise(times)}
    assert len(gaps) > 100  # not evenly spaced


def test_a_percentile_is_a_measured_value_and_none_when_it_never_arrived() -> None:
    values = [float(v) for v in range(1, 101)]
    assert latency.percentile(values, 0.50) == 50.0
    assert latency.percentile(values, 0.99) == 99.0
    assert latency.percentile(values, 1.0) == 100.0
    assert latency.percentile([3.0], 0.99) == 3.0
    assert latency.percentile([], 0.5) is None
    lost = [*values[:-2], float("inf"), float("inf")]
    assert latency.percentile(lost, 0.50) == 50.0
    assert latency.percentile(lost, 0.99) is None


def test_latency_runs_from_the_moment_a_webhook_was_due() -> None:
    sent = _sent(100)
    # The sender was held up for 2 s before the last webhook, which then arrived in 10 ms.
    due = sent[-1].due
    sent[-1] = Sent("e99", due, due + 2.0, due + 2.005, True, 1)
    receptions = [Reception(s.event, s.due + 0.02) for s in sent[:-1]]
    receptions.append(Reception("e99", due + 2.010))
    point = _measure(sent, receptions)
    assert (point.p50_ms, point.p99_ms, point.max_ms) == (20.0, 20.0, 2010.0)
    assert (point.ingest_p50_ms, point.sender_late_p99_ms) == (4.0, 1.0)
    assert (point.duplicates, point.missing, point.sender_retries) == (0, 0, 0)
    assert point.events[0] == (0, 0.0, 0.001, 0.005, 0.02)


def test_lost_repeated_and_refused_webhooks_are_counted() -> None:
    sent = _sent(10)
    sent[8] = Sent("e8", sent[8].due, sent[8].sent, sent[8].answered, True, 3)
    sent[9] = Sent("e9", sent[9].due, sent[9].sent, sent[9].answered, False, 1)
    # e0 arrives twice and only the first counts; e1 was accepted and never arrives; e9 was not
    # accepted, so nothing was promised about it.
    receptions = [Reception(s.event, s.due + 0.02) for s in sent[:9] if s.event != "e1"]
    receptions.append(Reception("e0", 200.0))
    point = _measure(sent, receptions)
    assert (point.sent, point.acknowledged) == (10, 9)
    assert (point.duplicates, point.missing, point.sender_retries) == (1, 1, 2)
    assert (point.p50_ms, point.p99_ms, point.max_ms) == (20.0, None, None)
    assert point.events[1][4] is None


def test_a_run_falls_behind_when_over_a_second_of_work_waits_at_the_end() -> None:
    sent = _sent(100)  # 10 a second for 10 s
    steady = _measure(sent, [Reception(s.event, s.due + 0.5) for s in sent])
    assert (steady.waiting_at_end, steady.fell_behind) == (5, False)
    # Delivered at half the rate it is sent: each webhook waits longer than the one before.
    slow = _measure(sent, [Reception(s.event, 100.0 + i * 0.2) for i, s in enumerate(sent)])
    assert slow.waiting_at_end == 50
    assert slow.fell_behind


def test_the_sender_keeps_its_times_while_earlier_answers_are_slow() -> None:
    seen: list[float] = []
    lock = threading.Lock()

    class Slow(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            with lock:
                seen.append(time.monotonic())
            self.rfile.read(int(self.headers["Content-Length"]))
            time.sleep(0.5)
            self.send_response(202)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, format: str, *args: object) -> None:
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Slow)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        url = f"http://127.0.0.1:{server.server_address[1]}/"
        times = [i * 0.05 for i in range(20)]  # one after another, they would take 10 s
        started, sent = latency._send(url, latency.signing.new_secret(), times)
    finally:
        server.shutdown()
        server.server_close()
    assert [s.event for s in sent] == [f"e{i}" for i in range(20)]
    assert all(s.acknowledged and s.answered - s.sent >= 0.5 for s in sent)
    assert [round(s.due - started, 6) for s in sent] == [round(t, 6) for t in times]
    assert all(s.sent >= s.due for s in sent)
    assert max(seen) - min(seen) < 3.0


def test_calibration_report_has_no_workers_and_hides_the_output_folder(tmp_path: Path) -> None:
    out = tmp_path / "out"
    args = ["--calibrate", "--rates", "100", "--seconds", "1", "--repeats", "2"]
    assert latency.main([*args, "--out", str(out)]) == 0
    assert "| - | 100 | 2 |" in (out / "summary.md").read_text()
    data = json.loads((out / "results.json").read_text())
    assert str(out) not in data["environment"]["command"]
    assert [p["repeat"] for p in data["points"]] == [1, 2]
    for p in data["points"]:
        assert (p["sent"], p["acknowledged"], p["missing"], p["duplicates"]) == (100, 100, 0, 0)
        assert 0 < p["p50_ms"] <= p["p99_ms"] <= p["max_ms"]


@pytest.mark.parametrize("bad", [["--rates", "0"], ["--seconds", "0"], ["--repeats", "0"]])
def test_values_that_measure_nothing_are_refused(bad: list[str]) -> None:
    with pytest.raises(SystemExit):
        latency.main(["--calibrate", *bad])


def test_stream_delivers_every_webhook_and_reads_its_latency(
    database_url: str, tmp_path: Path
) -> None:
    point = latency.stream(
        HookgateSystem(database_url),
        workers=2,
        rate=50,
        seconds=3,
        repeat=1,
        seed=1,
        log_dir=tmp_path,
    )
    assert (point.system, point.workers, point.sent, point.acknowledged) == (
        "hookgate",
        2,
        150,
        150,
    )
    assert (point.missing, point.duplicates, point.worker_restarts) == (0, 0, 0)
    assert point.p50_ms is not None and point.p99_ms is not None
    assert 0 < point.p50_ms <= point.p99_ms
    assert not point.fell_behind
    assert [e[0] for e in point.events] == list(range(150))
