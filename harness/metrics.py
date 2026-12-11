"""What a run measured, computed only from the sender's acks and the receiver's count."""

from __future__ import annotations

from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass

from harness.receiver import Reception
from harness.workload import Ack


@dataclass(frozen=True)
class Measures:
    sent: int
    acknowledged: int
    sender_retries: int  # requests to ingest beyond the first per event
    delivered: int  # acknowledged events that reached the receiver at least once
    missing: tuple[str, ...]  # acknowledged events that never reached it before the deadline
    duplicates: int  # requests beyond the first per event: side effects that happened twice
    max_copies: int  # the most times any one event arrived
    recovery_seconds: float | None  # fault -> first arrival of the last acknowledged event


def measure(
    acks: Sequence[Ack], receptions: Sequence[Reception], *, fault_at: float | None
) -> Measures:
    acknowledged = [a.event for a in acks if a.acknowledged]
    copies = Counter(r.event for r in receptions)
    first_arrival: dict[str, float] = {}
    for r in receptions:
        first_arrival.setdefault(r.event, r.at)
    missing = tuple(e for e in acknowledged if e not in first_arrival)

    recovery = None
    if fault_at is not None and acknowledged and not missing:
        recovery = max(0.0, max(first_arrival[e] for e in acknowledged) - fault_at)

    return Measures(
        sent=len(acks),
        acknowledged=len(acknowledged),
        sender_retries=sum(a.attempts - 1 for a in acks),
        delivered=len(acknowledged) - len(missing),
        missing=missing,
        duplicates=sum(copies.values()) - len(copies),
        max_copies=max(copies.values(), default=0),
        recovery_seconds=recovery,
    )
