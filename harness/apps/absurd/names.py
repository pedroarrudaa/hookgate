"""Names and settings the worker and ingest must agree on."""

QUEUE = "deliveries"
TASK = "deliver"
MAX_ATTEMPTS = 12
# After a failed attempt, or a claim that expired, the next waits 1 s, then 2, 4, ...
RETRY_STRATEGY = {"kind": "exponential", "base_seconds": 1.0, "factor": 2.0}
