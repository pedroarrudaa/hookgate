"""Webhook signatures in the Standard Webhooks format (https://www.standardwebhooks.com).

A sender signs ``"{id}.{timestamp}.{body}"`` with HMAC-SHA256 and sends three headers:

    webhook-id:        a unique message id
    webhook-timestamp: Unix seconds
    webhook-signature: space-separated "v1,<base64 signature>" entries

The same functions are used in both directions: ``verify`` on inbound webhooks, ``sign`` on
the deliveries hookgate sends. A source may hold several secrets at once, so a secret can be
rotated without dropping traffic: the sender switches to the new one while the old one is
still accepted.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
from collections.abc import Mapping, Sequence

SECRET_PREFIX = "whsec_"  # noqa: S105 (a format prefix, not a secret)
DEFAULT_TOLERANCE_SECONDS = 5 * 60
MAX_ID_LENGTH = 256


class VerificationError(Exception):
    """The request is not a valid, fresh, correctly signed webhook. ``reason`` is safe to log."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


def decode_secret(secret: str) -> bytes:
    """Turn ``whsec_<base64>`` (or bare base64) into key bytes."""
    encoded = secret.removeprefix(SECRET_PREFIX)
    try:
        key = base64.b64decode(encoded, validate=True)
    except binascii.Error as exc:
        raise ValueError("secret is not valid base64") from exc
    if len(key) < 24:
        raise ValueError("secret must be at least 24 bytes")
    return key


def _signed_content(msg_id: str, timestamp: int, body: bytes) -> bytes:
    return f"{msg_id}.{timestamp}.".encode() + body


def _check_id(msg_id: str) -> None:
    # The signed content joins fields with ".", so an id containing "." would make two
    # different (id, timestamp, body) triples produce the same bytes. Rejecting it removes
    # the ambiguity instead of relying on the timestamp check to catch a forged split.
    if not msg_id or len(msg_id) > MAX_ID_LENGTH or "." in msg_id or not msg_id.isprintable():
        raise VerificationError("invalid webhook-id")


def sign(key: bytes, msg_id: str, timestamp: int, body: bytes) -> str:
    """Return one ``v1,<base64>`` signature entry."""
    _check_id(msg_id)
    digest = hmac.new(key, _signed_content(msg_id, timestamp, body), hashlib.sha256).digest()
    return "v1," + base64.b64encode(digest).decode()


def signature_headers(key: bytes, msg_id: str, timestamp: int, body: bytes) -> dict[str, str]:
    """The three headers to send with ``body``."""
    return {
        "webhook-id": msg_id,
        "webhook-timestamp": str(timestamp),
        "webhook-signature": sign(key, msg_id, timestamp, body),
    }


def verify(
    keys: Sequence[bytes],
    headers: Mapping[str, str],
    body: bytes,
    *,
    now: int,
    tolerance: int = DEFAULT_TOLERANCE_SECONDS,
) -> str:
    """Check a webhook and return its id; raise ``VerificationError`` otherwise.

    ``now`` is passed in rather than read from the clock so the time window is testable.
    The window is symmetric: a timestamp too far in the future is rejected like a stale one,
    otherwise a captured request signed with a future timestamp could be replayed later.
    """
    if not keys:
        raise VerificationError("no secret configured")
    lowered = {k.lower(): v for k, v in headers.items()}
    msg_id = lowered.get("webhook-id", "")
    raw_ts = lowered.get("webhook-timestamp", "")
    raw_sigs = lowered.get("webhook-signature", "")

    _check_id(msg_id)
    if not raw_ts.isascii() or not raw_ts.isdigit() or len(raw_ts) > 12:
        raise VerificationError("invalid webhook-timestamp")
    timestamp = int(raw_ts)
    if abs(now - timestamp) > tolerance:
        raise VerificationError("timestamp outside tolerance")

    candidates = [
        entry.split(",", 1)[1].encode() for entry in raw_sigs.split() if entry.startswith("v1,")
    ]
    if not candidates:
        raise VerificationError("no v1 signature")

    content = _signed_content(msg_id, timestamp, body)
    for key in keys:
        expected = base64.b64encode(hmac.new(key, content, hashlib.sha256).digest())
        # compare_digest runs in time independent of where the bytes differ, so response
        # timing does not reveal how many leading bytes of a forged signature were right.
        if any(hmac.compare_digest(expected, candidate) for candidate in candidates):
            return msg_id
    raise VerificationError("signature mismatch")
