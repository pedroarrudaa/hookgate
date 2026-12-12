"""Standard Webhooks signing, written separately from hookgate's on purpose.

The harness is a client of the system under test. Signing with its own few lines, rather than
importing hookgate's module, keeps the harness from depending on the code it measures, and the
tests check that the two implementations agree.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import secrets


def new_secret() -> str:
    return "whsec_" + base64.b64encode(secrets.token_bytes(32)).decode()


def _sign(secret: str, msg_id: str, timestamp: int, body: bytes) -> str:
    key = base64.b64decode(secret.removeprefix("whsec_"))
    content = f"{msg_id}.{timestamp}.".encode() + body
    return base64.b64encode(hmac.new(key, content, hashlib.sha256).digest()).decode()


def headers(secret: str, msg_id: str, timestamp: int, body: bytes) -> dict[str, str]:
    return {
        "webhook-id": msg_id,
        "webhook-timestamp": str(timestamp),
        "webhook-signature": f"v1,{_sign(secret, msg_id, timestamp, body)}",
    }


def verify(
    secret: str, msg_id: str, timestamp: str, signature: str, body: bytes, *, now: int
) -> bool:
    """What the ingest apps of the other systems check, so every system does the same work per
    webhook: a valid v1 signature and a timestamp within five minutes."""
    if not msg_id or not timestamp.isdigit() or abs(now - int(timestamp)) > 300:
        return False
    expected = _sign(secret, msg_id, int(timestamp), body)
    return any(
        hmac.compare_digest(expected, part.removeprefix("v1,"))
        for part in signature.split()
        if part.startswith("v1,")
    )
