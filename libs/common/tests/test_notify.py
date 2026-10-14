import json

import httpx
import pytest
from newsagent.common import notify
from newsagent.common.notify import EmailNotifier, MultiNotifier, NotifyError, TelegramNotifier

TOKEN = "123456:SECRET-TOKEN"
URL = f"https://api.telegram.org/bot{TOKEN}/sendMessage"


async def test_telegram_payload_and_truncation(respx_mock):
    route = respx_mock.post(URL).respond(200, json={"ok": True})
    async with httpx.AsyncClient() as http:
        n = TelegramNotifier(http, TOKEN, {"me": "42"})
        await n.send("telegram:me", "subj", "a<b>" + "x" * 5000)
    body = json.loads(route.calls.last.request.content)
    assert body["chat_id"] == "42"
    assert body["parse_mode"] == "HTML"
    assert body["disable_web_page_preview"] is True
    assert len(body["text"]) == 4096
    assert body["text"].startswith("a&lt;b&gt;")
    assert body["text"].endswith("…")


async def test_telegram_short_text_untouched(respx_mock):
    route = respx_mock.post(URL).respond(200, json={"ok": True})
    async with httpx.AsyncClient() as http:
        await TelegramNotifier(http, TOKEN, {"me": "42"}).send("telegram:me", "s", "ciao & co")
    assert json.loads(route.calls.last.request.content)["text"] == "ciao &amp; co"


async def test_telegram_http_error_does_not_leak_token(respx_mock):
    respx_mock.post(URL).respond(500, text="boom")
    async with httpx.AsyncClient() as http:
        n = TelegramNotifier(http, TOKEN, {"me": "42"})
        with pytest.raises(NotifyError) as ei:
            await n.send("telegram:me", "s", "t")
    assert "status=500" in str(ei.value)
    assert "SECRET-TOKEN" not in str(ei.value) + repr(ei.value)
    assert ei.value.__cause__ is None
    assert ei.value.__suppress_context__


async def test_telegram_transport_error_does_not_leak_token(respx_mock):
    respx_mock.post(URL).mock(side_effect=httpx.ConnectError(f"cannot reach {URL}"))
    async with httpx.AsyncClient() as http:
        n = TelegramNotifier(http, TOKEN, {"me": "42"})
        with pytest.raises(NotifyError) as ei:
            await n.send("telegram:me", "s", "t")
    assert "SECRET-TOKEN" not in str(ei.value) + repr(ei.value)
    assert ei.value.__cause__ is None
    assert ei.value.__suppress_context__


async def test_telegram_unknown_chat_raises_value_error():
    async with httpx.AsyncClient() as http:
        n = TelegramNotifier(http, TOKEN, {"me": "42"})
        with pytest.raises(ValueError):
            await n.send("telegram:other", "s", "t")


def make_email(**kw):
    args = {
        "host": "smtp.example.com",
        "port": 587,
        "user": "u",
        "password": "p",
        "sender": "bot@example.com",
        "recipients": {"me": "me@example.com"},
    }
    args.update(kw)
    return EmailNotifier(**args)


@pytest.fixture
def smtp_calls(monkeypatch):
    calls = []

    async def fake_send(message, **kwargs):
        calls.append((message, kwargs))

    monkeypatch.setattr(notify.aiosmtplib, "send", fake_send)
    return calls


async def test_email_multipart_starttls(smtp_calls):
    await make_email().send("email:me", "Subj", "plain", "<b>html</b>")
    msg, kw = smtp_calls[0]
    assert msg["Subject"] == "Subj"
    assert msg["To"] == "me@example.com"
    assert msg["From"] == "bot@example.com"
    assert msg.get_content_type() == "multipart/alternative"
    assert msg.get_body(("plain",)).get_content().strip() == "plain"
    assert "<b>html</b>" in msg.get_body(("html",)).get_content()
    assert kw["hostname"] == "smtp.example.com"
    assert kw["port"] == 587
    assert kw["start_tls"] is True
    assert kw["use_tls"] is False
    assert kw["username"] == "u"
    assert kw["password"] == "p"


async def test_email_implicit_tls_and_no_credentials(smtp_calls):
    await make_email(port=465, user="", password="").send("email:me", "S", "plain")
    msg, kw = smtp_calls[0]
    assert kw["use_tls"] is True
    assert kw["start_tls"] is False
    assert kw["username"] is None and kw["password"] is None
    assert msg.get_body(("html",)) is None


async def test_email_unknown_recipient(smtp_calls):
    with pytest.raises(ValueError):
        await make_email().send("email:nobody", "S", "t")


class Rec:
    def __init__(self):
        self.calls = []

    async def send(self, channel, subject, text, html=None):
        self.calls.append((channel, subject, text, html))


async def test_routing_dispatches_by_kind():
    tg, em = Rec(), Rec()
    m = MultiNotifier({"telegram": tg, "email": em})
    await m.send("telegram:me", "s", "t")
    await m.send("email:me", "s", "t", "<p>")
    assert tg.calls == [("telegram:me", "s", "t", None)]
    assert em.calls == [("email:me", "s", "t", "<p>")]


async def test_routing_unknown_channel_raises():
    m = MultiNotifier({"telegram": Rec()})
    for bad in ("email:me", "sms:me", "nocolon"):
        with pytest.raises(ValueError):
            await m.send(bad, "s", "t")


async def test_routing_unknown_name_raises():
    class Strict:
        async def send(self, channel, subject, text, html=None):
            raise ValueError(f"unknown {channel}")

    with pytest.raises(ValueError):
        await MultiNotifier({"telegram": Strict()}).send("telegram:zzz", "s", "t")


async def test_email_subject_control_chars_stripped(smtp_calls):
    await make_email().send("email:me", "Line1\nLine2\r\tX", "plain")
    assert smtp_calls[0][0]["Subject"] == "Line1 Line2 X"


async def test_telegram_truncation_never_cuts_entity(respx_mock):
    route = respx_mock.post(URL).respond(200, json={"ok": True})
    async with httpx.AsyncClient() as http:
        # "&" escapes to "&amp;" (5 chars); the offset makes the cut fall inside an entity
        await TelegramNotifier(http, TOKEN, {"me": "42"}).send("telegram:me", "s", "x" + "&" * 5000)
    body = json.loads(route.calls.last.request.content)["text"]
    assert len(body) <= 4096
    assert body.endswith("&amp;…")


async def test_telegram_unsafe_url_becomes_notify_error_without_token():
    from newsagent.common.netguard import ResponseTooLarge, UnsafeURLError

    class _Boom:
        def __init__(self, exc):
            self.exc = exc

        async def post(self, url, **kw):
            raise self.exc

    for exc in (
        UnsafeURLError(f"blocked https://api.telegram.org/bot{TOKEN}/x", reason="private_ip"),
        ResponseTooLarge(f"too big https://api.telegram.org/bot{TOKEN}/x", reason="too_large"),
    ):
        n = TelegramNotifier(_Boom(exc), TOKEN, {"me": "42"})
        with pytest.raises(NotifyError) as ei:
            await n.send("telegram:me", "s", "t")
        assert TOKEN not in str(ei.value)
        assert ei.value.__cause__ is None
        assert ei.value.__suppress_context__ is True
