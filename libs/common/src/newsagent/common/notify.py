"""Outbound notification channels (Telegram, email) behind a single routing facade.

Security: the Telegram URL embeds the bot token in its path, so it must never reach logs or
exception messages. Failures are re-raised as ``NotifyError`` built here, without the original
httpx exception (``from None``), whose text contains the URL.
"""

import html as html_lib
import re
from collections.abc import Mapping
from email.message import EmailMessage
from typing import Protocol

import aiosmtplib
import httpx
from newsagent.common.netguard import UnsafeURLError

TELEGRAM_LIMIT = 4096
_ELLIPSIS = "…"


class NotifyError(Exception):
    """A delivery attempt failed (message never contains credentials)."""


class Notifier(Protocol):
    async def send(
        self, channel: str, subject: str, text: str, html: str | None = None
    ) -> None: ...


def _lookup(mapping: Mapping[str, str], channel: str, kind: str) -> str:
    _, _, name = channel.partition(":")
    try:
        return mapping[name]
    except KeyError:
        raise ValueError(f"unknown {kind} target {name!r} in channel {channel!r}") from None


def _truncate(text: str, limit: int) -> str:
    """Cut to ``limit`` chars ending in an ellipsis, never leaving a partial ``&...;`` entity."""
    if len(text) <= limit:
        return text
    cut = text[: limit - len(_ELLIPSIS)]
    amp = cut.rfind("&")
    if amp != -1 and ";" not in cut[amp:]:
        cut = cut[:amp]
    return cut + _ELLIPSIS


_CONTROL_RE = re.compile(r"[\x00-\x1f\x7f]+")


class TelegramNotifier:
    def __init__(self, http: httpx.AsyncClient, bot_token: str, chats: Mapping[str, str]) -> None:
        self._http = http
        self._url = f"https://api.telegram.org/bot{bot_token}/sendMessage"
        self._chats = chats

    async def send(self, channel: str, subject: str, text: str, html: str | None = None) -> None:
        chat_id = _lookup(self._chats, channel, "telegram")
        # Truncate after escaping (the limit applies to the sent text); _truncate avoids
        # leaving a partial entity at the cut.
        body = _truncate(html_lib.escape(text), TELEGRAM_LIMIT)
        try:
            resp = await self._http.post(
                self._url,
                json={
                    "chat_id": chat_id,
                    "text": body,
                    "parse_mode": "HTML",
                    "disable_web_page_preview": True,
                },
            )
        except httpx.HTTPError as exc:
            raise NotifyError(f"telegram send failed: {type(exc).__name__}") from None
        except UnsafeURLError as exc:
            # Never propagate the URL: it embeds the bot token.
            raise NotifyError(f"telegram send failed: blocked ({exc.reason})") from None
        if resp.status_code >= 400:
            raise NotifyError(f"telegram send failed: status={resp.status_code}") from None


class EmailNotifier:
    def __init__(
        self,
        host: str,
        port: int,
        user: str,
        password: str,
        sender: str,
        recipients: Mapping[str, str],
    ) -> None:
        self._host = host
        self._port = port
        self._user = user
        self._password = password
        self._sender = sender
        self._recipients = recipients

    async def send(self, channel: str, subject: str, text: str, html: str | None = None) -> None:
        to = _lookup(self._recipients, channel, "email")
        msg = EmailMessage()
        msg["Subject"] = _CONTROL_RE.sub(" ", subject).strip()
        msg["From"] = self._sender
        msg["To"] = to
        msg.set_content(text)
        if html is not None:
            msg.add_alternative(html, subtype="html")
        await aiosmtplib.send(
            msg,
            hostname=self._host,
            port=self._port,
            start_tls=self._port == 587,
            use_tls=self._port == 465,
            username=self._user or None,
            password=self._password or None,
        )


class MultiNotifier:
    """Routes ``"<kind>:<name>"`` channels to the notifier registered for ``kind``."""

    def __init__(self, by_kind: dict[str, Notifier]) -> None:
        self._by_kind = by_kind

    async def send(self, channel: str, subject: str, text: str, html: str | None = None) -> None:
        kind, sep, _ = channel.partition(":")
        notifier = self._by_kind.get(kind) if sep else None
        if notifier is None:
            raise ValueError(f"unconfigured notification channel {channel!r}")
        await notifier.send(channel, subject, text, html)
