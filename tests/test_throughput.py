"""The throughput measurement: how a drain is read, the keep-alive receiver, the calibration,
and a whole drain against real hookgate processes."""

import http.client
import json
import time
from pathlib import Path

import pytest

from harness import throughput
from harness.receiver import CountingReceiver, Reception
from harness.systems.hookgate import HookgateSystem


def test_throughput_is_read_between_the_10th_and_90th_percentile_of_first_arrivals() -> None:
    # 100 events, one every 10 ms from 1 s after the workers started; e0 arrives twice; e100
    # was acknowledged and never arrived.
    receptions = [Reception(f"w1-r1-e{i}", 10.0 + i / 100) for i in range(100)]
    receptions.append(Reception("w1-r1-e0", 12.0))
    point = throughput.measure(
        system="s",
        workers=1,
        repeat=1,
        backlog=101,
        acknowledged={f"w1-r1-e{i}" for i in range(101)},
        receptions=receptions,
        started=9.0,
    )
    assert point.per_second == 100.0
    assert point.first_arrival_seconds == 1.0
    assert point.last_arrival_seconds == 1.99
    assert (point.duplicates, point.missing, point.acknowledged) == (1, 1, 101)
    assert point.arrivals[0] == (0, 1.0)
    assert point.arrivals[-1] == (0, 3.0)


def test_keep_alive_receiver_answers_several_requests_on_one_connection() -> None:
    receiver = CountingReceiver(keep_alive=True).start()
    try:
        conn = http.client.HTTPConnection(*receiver.address, timeout=5)
        for event in ("a", "b"):
            conn.request("POST", "/hook", body=json.dumps({"id": event}))
            response = conn.getresponse()
            response.read()
            assert response.status == 200
        conn.close()
        assert [r.event for r in receiver.snapshot()] == ["a", "b"]
    finally:
        receiver.close()


def test_calibration_counts_every_request_the_clients_send() -> None:
    point = throughput.calibrate(clients=2, repeat=1, requests=400)
    assert (point.system, point.workers, point.acknowledged) == ("calibration", 2, 400)
    assert (point.missing, point.duplicates) == (0, 0)
    assert point.per_second is not None and point.per_second > 0


def test_calibration_report_names_the_clients_and_hides_the_output_folder(
    tmp_path: Path,
) -> None:
    out = tmp_path / "out"
    args = ["--calibrate", "--workers", "1", "--backlog", "200", "--repeats", "1"]
    assert throughput.main([*args, "--out", str(out)]) == 0
    summary = (out / "summary.md").read_text()
    assert "| Clients |" in summary
    assert "| 1 | 1 |" in summary
    data = json.loads((out / "results.json").read_text())
    assert str(out) not in data["environment"]["command"]
    assert len(data["points"]) == 1
    assert data["points"][0]["workers"] == 1


def test_drain_delivers_the_whole_backlog(database_url: str, tmp_path: Path) -> None:
    point = throughput.drain(
        HookgateSystem(database_url), workers=2, repeat=1, backlog=300, log_dir=tmp_path
    )
    assert (point.system, point.workers, point.acknowledged) == ("hookgate", 2, 300)
    assert (point.missing, point.duplicates, point.worker_restarts) == (0, 0, 0)
    assert point.per_second is not None and point.per_second > 0
    assert point.fill_seconds is not None
    assert sorted({n for n, _ in point.arrivals}) == list(range(300))
    assert point.first_arrival_seconds is not None and point.first_arrival_seconds > 0


def test_a_point_during_which_the_machine_slept_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    awake = throughput._Awake()
    awake.check()  # awake: nothing to refuse
    wall = time.time()
    monkeypatch.setattr(throughput.time, "time", lambda: wall + 600)  # 10 min of wall clock
    with pytest.raises(throughput.MachineSlept):
        awake.check()
