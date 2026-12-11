"""Retry delays: capped exponential backoff with full jitter.

After the n-th failed attempt (n >= 1) the ceiling is ``min(cap, base * 2**(n-1))`` and the
delay is drawn uniformly from ``[floor, ceiling]``. Spreading retries over the whole interval,
rather than all clients waiting exactly ``base * 2**(n-1)``, keeps a receiver that just came
back from being hit by every queued delivery in the same second.

The random source is injected so tests and the docs can reproduce a schedule exactly.
"""

from __future__ import annotations

import math
import random
from dataclasses import dataclass


@dataclass(frozen=True)
class Backoff:
    base: float = 5.0
    cap: float = 6 * 60 * 60.0
    floor: float = 1.0

    def __post_init__(self) -> None:
        if not 0 < self.floor <= self.base <= self.cap:
            raise ValueError("need 0 < floor <= base <= cap")

    def ceiling(self, attempt: int) -> float:
        """Largest delay after failed attempt number ``attempt`` (1-based)."""
        if attempt < 1:
            raise ValueError("attempt is 1-based")
        # Compare exponents before computing 2**n, so a large attempt count cannot overflow.
        if attempt - 1 >= 64:
            return self.cap
        return min(self.cap, math.ldexp(self.base, attempt - 1))  # base * 2**(attempt-1)

    def delay(self, attempt: int, rng: random.Random) -> float:
        return rng.uniform(self.floor, self.ceiling(attempt))

    def worst_case_total(self, attempts: int) -> float:
        """Upper bound on the time between the first attempt and the last one."""
        return sum(self.ceiling(n) for n in range(1, attempts))
