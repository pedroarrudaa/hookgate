import random

import pytest

from hookgate.backoff import Backoff


def test_ceiling_doubles_until_the_cap() -> None:
    b = Backoff(base=5, cap=60, floor=1)
    assert [b.ceiling(n) for n in range(1, 7)] == [5, 10, 20, 40, 60, 60]


def test_huge_attempt_numbers_do_not_overflow() -> None:
    assert Backoff().ceiling(10_000) == Backoff().cap


def test_delays_stay_inside_floor_and_ceiling() -> None:
    b = Backoff(base=5, cap=300, floor=1)
    rng = random.Random(7)
    for attempt in range(1, 15):
        for _ in range(500):
            assert b.floor <= b.delay(attempt, rng) <= b.ceiling(attempt)


def test_same_seed_same_schedule() -> None:
    b = Backoff()
    first = [b.delay(n, random.Random(42)) for n in range(1, 10)]
    again = [b.delay(n, random.Random(42)) for n in range(1, 10)]
    assert first == again


def test_jitter_spreads_retries() -> None:
    # 1,000 deliveries failing at the same moment must not all retry in the same second.
    b = Backoff(base=5, cap=3600, floor=1)
    rng = random.Random(1)
    seconds = {int(b.delay(8, rng)) for _ in range(1000)}  # ceiling 640 s
    assert len(seconds) > 400


def test_default_schedule_gives_up_within_three_hours() -> None:
    # 12 attempts = 11 waits; ceilings 5, 10, ..., 5120 s sum to 5 * (2**11 - 1) s.
    assert Backoff().worst_case_total(12) == 5 * (2**11 - 1)
    assert Backoff().worst_case_total(12) < 3 * 3600


@pytest.mark.parametrize(
    "kwargs", [{"floor": 0}, {"floor": 10, "base": 5}, {"base": 100, "cap": 10}]
)
def test_invalid_parameters(kwargs: dict[str, float]) -> None:
    with pytest.raises(ValueError):
        Backoff(**kwargs)


def test_attempt_is_one_based() -> None:
    with pytest.raises(ValueError):
        Backoff().ceiling(0)
