"""API keys and signed feedback tokens (spec 7.1, 7.3)."""

import base64
import binascii
import hashlib
import hmac
import secrets
from datetime import datetime
from uuid import UUID

KEY_PREFIX = "nsa_"


class InvalidToken(Exception):
    """Feedback token is malformed, forged or expired (details are never exposed)."""


def generate_key() -> str:
    return KEY_PREFIX + secrets.token_urlsafe(32)


def hash_key(key: str) -> str:
    return hashlib.sha256(key.encode()).hexdigest()


def key_prefix(key: str) -> str:
    """First 8 characters after the `nsa_` marker (safe to display)."""
    return key.removeprefix(KEY_PREFIX)[:8]


def _b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def _unb64(text: str) -> bytes:
    try:
        return base64.b64decode(
            text.encode("ascii") + b"=" * (-len(text) % 4), altchars=b"-_", validate=True
        )
    except (binascii.Error, UnicodeEncodeError) as exc:
        raise InvalidToken("bad base64") from exc


def _mac(secret: str, payload: bytes) -> bytes:
    return hmac.new(secret.encode(), payload, hashlib.sha256).digest()


def sign_feedback(
    secret: str, user_id: UUID, topic_id: str, article_id: str, vote: int, exp: datetime
) -> str:
    if not secret:
        raise ValueError("feedback secret must not be empty")
    if vote not in (-1, 1):
        raise ValueError("vote must be -1 or 1")
    if "|" in topic_id or "|" in article_id:
        raise ValueError("ids must not contain '|'")
    payload = f"{user_id}|{topic_id}|{article_id}|{vote}|{int(exp.timestamp())}".encode()
    return f"{_b64(payload)}.{_b64(_mac(secret, payload))}"


def verify_feedback(secret: str, token: str, now: datetime) -> tuple[UUID, str, str, int]:
    if not secret:
        raise InvalidToken("no secret configured")
    parts = token.split(".")
    if len(parts) != 2 or not all(parts):
        raise InvalidToken("bad format")
    payload, sig = _unb64(parts[0]), _unb64(parts[1])
    if not hmac.compare_digest(sig, _mac(secret, payload)):
        raise InvalidToken("bad signature")
    try:
        user, topic_id, article_id, vote, exp = payload.decode().split("|")
        user_id, vote_i, exp_i = UUID(user), int(vote), int(exp)
    except ValueError as exc:  # includes UnicodeDecodeError and unpacking errors
        raise InvalidToken("bad payload") from exc
    if vote_i not in (-1, 1):
        raise InvalidToken("bad vote")
    if exp_i < int(now.timestamp()):
        raise InvalidToken("expired")
    return user_id, topic_id, article_id, vote_i
