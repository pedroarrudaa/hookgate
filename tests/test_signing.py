import base64

import pytest

from hookgate.signing import (
    VerificationError,
    decode_secret,
    sign,
    signature_headers,
    verify,
)

KEY = b"k" * 32
OTHER = b"o" * 32
BODY = b'{"type":"invoice.paid","amount":4200}'
NOW = 1_765_000_000


def headers(key: bytes = KEY, msg_id: str = "msg_1", ts: int = NOW, body: bytes = BODY) -> dict:
    return signature_headers(key, msg_id, ts, body)


def test_roundtrip_returns_message_id() -> None:
    assert verify([KEY], headers(), BODY, now=NOW) == "msg_1"


def test_header_names_are_case_insensitive() -> None:
    h = {k.upper(): v for k, v in headers().items()}
    assert verify([KEY], h, BODY, now=NOW) == "msg_1"


def test_interoperates_with_the_standard_webhooks_reference_example() -> None:
    # Example published with the Standard Webhooks / Svix documentation.
    key = decode_secret("whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw")
    body = b'{"test": 2432232314}'
    assert (
        sign(key, "msg_p5jXN8AQM9LWM0D4loKWxJek", 1614265330, body)
        == "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE="
    )


@pytest.mark.parametrize(
    ("tamper", "reason"),
    [
        (lambda h, b: (h, b + b" "), "signature mismatch"),
        (lambda h, b: ({**h, "webhook-id": "msg_2"}, b), "signature mismatch"),
        (lambda h, b: ({**h, "webhook-timestamp": str(NOW + 1)}, b), "signature mismatch"),
        (lambda h, b: ({**h, "webhook-signature": "v1,AAAA"}, b), "signature mismatch"),
        (lambda h, b: ({**h, "webhook-signature": ""}, b), "no v1 signature"),
        (lambda h, b: ({k: v for k, v in h.items() if k != "webhook-id"}, b), "invalid webhook-id"),
        (lambda h, b: ({**h, "webhook-timestamp": "12a"}, b), "invalid webhook-timestamp"),
        (lambda h, b: ({**h, "webhook-timestamp": "-5"}, b), "invalid webhook-timestamp"),
    ],
)
def test_any_change_is_rejected(tamper, reason: str) -> None:  # type: ignore[no-untyped-def]
    h, b = tamper(headers(), BODY)
    with pytest.raises(VerificationError) as exc:
        verify([KEY], h, b, now=NOW)
    assert exc.value.reason == reason


def test_wrong_key_is_rejected() -> None:
    with pytest.raises(VerificationError, match="signature mismatch"):
        verify([OTHER], headers(), BODY, now=NOW)


def test_rotation_accepts_old_and_new_key() -> None:
    assert verify([OTHER, KEY], headers(KEY), BODY, now=NOW) == "msg_1"
    assert verify([OTHER, KEY], headers(OTHER), BODY, now=NOW) == "msg_1"


def test_one_valid_entry_among_several_is_enough() -> None:
    h = headers()
    h["webhook-signature"] = "v2,ignored v1,AAAA " + h["webhook-signature"]
    assert verify([KEY], h, BODY, now=NOW) == "msg_1"


@pytest.mark.parametrize("skew", [-301, 301])
def test_stale_and_future_timestamps_are_rejected(skew: int) -> None:
    with pytest.raises(VerificationError, match="timestamp outside tolerance"):
        verify([KEY], headers(ts=NOW + skew), BODY, now=NOW)


@pytest.mark.parametrize("skew", [-300, 300])
def test_tolerance_boundary_is_inclusive(skew: int) -> None:
    assert verify([KEY], headers(ts=NOW + skew), BODY, now=NOW) == "msg_1"


def test_id_with_a_dot_cannot_be_used_to_shift_field_boundaries() -> None:
    # "a.1765000000" + "." + body would sign the same bytes as id "a" with that timestamp.
    with pytest.raises(VerificationError, match="invalid webhook-id"):
        sign(KEY, "a.1", NOW, BODY)
    h = headers()
    h["webhook-id"] = "a.1"
    with pytest.raises(VerificationError, match="invalid webhook-id"):
        verify([KEY], h, BODY, now=NOW)


def test_no_keys_configured_is_an_error_not_a_pass() -> None:
    with pytest.raises(VerificationError, match="no secret configured"):
        verify([], headers(), BODY, now=NOW)


def test_decode_secret() -> None:
    raw = b"s" * 32
    encoded = base64.b64encode(raw).decode()
    assert decode_secret("whsec_" + encoded) == raw
    assert decode_secret(encoded) == raw
    with pytest.raises(ValueError, match="base64"):
        decode_secret("whsec_not base64!")
    with pytest.raises(ValueError, match="24 bytes"):
        decode_secret("whsec_" + base64.b64encode(b"short").decode())
