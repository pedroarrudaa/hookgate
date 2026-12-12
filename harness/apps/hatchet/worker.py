"""A Hatchet worker running the delivery task, 8 at a time.

The SDK runs a second process next to this one, which holds the stream to the engine and sends
the heartbeats; the harness signals the whole process group, so both stop together.
"""

from __future__ import annotations

import os

from deliver import deliver, hatchet

if __name__ == "__main__":
    hatchet.worker(
        os.environ.get("HARNESS_WORKER_NAME", "worker"),
        slots=int(os.environ.get("HARNESS_SLOTS", "8")),
        workflows=[deliver],
    ).start()
