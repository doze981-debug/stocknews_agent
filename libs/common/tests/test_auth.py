from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from newsagent.common import auth
from newsagent.common.auth import InvalidToken

NOW = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
SECRET = "s3cret"


def _tok(vote=1, exp=None, topic="t-1abc", article="ab12"):
    uid = uuid4()
    return uid, auth.sign_feedback(
        SECRET, uid, topic, article, vote, exp or NOW + timedelta(days=30)
    )


def test_feedback_token_roundtrip():
    uid, tok = _tok()
    assert auth.verify_feedback(SECRET, tok, NOW) == (uid, "t-1abc", "ab12", 1)
    _, tok = _tok(vote=-1)
    assert auth.verify_feedback(SECRET, tok, NOW)[3] == -1


def test_feedback_token_tampered_vote_rejected():
    import base64

    _, tok = _tok(vote=-1)
    p, sig = tok.split(".")
    raw = base64.urlsafe_b64decode(p + "=" * (-len(p) % 4)).decode().replace("|-1|", "|1|")
    forged = base64.urlsafe_b64encode(raw.encode()).rstrip(b"=").decode() + "." + sig
    with pytest.raises(InvalidToken):
        auth.verify_feedback(SECRET, forged, NOW)


def test_feedback_token_expired_rejected():
    _, tok = _tok(exp=NOW - timedelta(seconds=1))
    with pytest.raises(InvalidToken):
        auth.verify_feedback(SECRET, tok, NOW)


def test_feedback_token_wrong_secret_and_malformed():
    _, tok = _tok()
    with pytest.raises(InvalidToken):
        auth.verify_feedback("other", tok, NOW)
    for bad in ["", "abc", "a.b.c", "!!!.???", tok.split(".")[0] + ".", "." + tok.split(".")[1]]:
        with pytest.raises(InvalidToken):
            auth.verify_feedback(SECRET, bad, NOW)


def test_feedback_token_bad_vote_and_uuid_rejected():
    import base64
    import hashlib
    import hmac

    def mk(payload: str) -> str:
        b = lambda x: base64.urlsafe_b64encode(x).rstrip(b"=").decode()
        raw = payload.encode()
        return b(raw) + "." + b(hmac.new(SECRET.encode(), raw, hashlib.sha256).digest())

    exp = int((NOW + timedelta(days=1)).timestamp())
    with pytest.raises(InvalidToken):
        auth.verify_feedback(SECRET, mk(f"{uuid4()}|t|a|0|{exp}"), NOW)
    with pytest.raises(InvalidToken):
        auth.verify_feedback(SECRET, mk(f"not-a-uuid|t|a|1|{exp}"), NOW)
    with pytest.raises(InvalidToken):
        auth.verify_feedback(SECRET, mk(f"{uuid4()}|t|a|1|xx"), NOW)


def test_sign_rejects_empty_secret_and_pipe_in_topic():
    with pytest.raises(ValueError):
        auth.sign_feedback("", uuid4(), "t", "a", 1, NOW)
    with pytest.raises(ValueError):
        auth.sign_feedback(SECRET, uuid4(), "t|x", "a", 1, NOW)
    with pytest.raises(ValueError):
        auth.sign_feedback(SECRET, uuid4(), "t", "a", 2, NOW)


def test_hash_key_stable_and_prefix():
    k = auth.generate_key()
    assert k.startswith("nsa_") and len(k) >= 40
    assert auth.generate_key() != k
    assert auth.hash_key(k) == auth.hash_key(k) and len(auth.hash_key(k)) == 64
    assert auth.key_prefix("nsa_abcdefghijkl") == "abcdefgh"
