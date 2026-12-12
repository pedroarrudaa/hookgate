"""Register the delivery workflow with the engine before ingest takes traffic.

Workers register their workflows when they start. Until one has, the engine acknowledges a
trigger for the workflow (it returns a run ID) but never creates the run, so a webhook accepted
in that window is lost. A deployment registers its workflows first; so does the harness, with
the call a worker makes at start. This worker is never started.
"""

from __future__ import annotations

from deliver import deliver, hatchet

if __name__ == "__main__":
    hatchet.worker("register").register_workflow(deliver)
