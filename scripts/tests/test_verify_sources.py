import sys
from pathlib import Path

import httpx
from newsagent.contracts.topics import SourceSpec

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import verify_sources as vs

RSS = b"<?xml version='1.0'?><rss version='2.0'><channel><title>t</title><item><title>a</title></item><item><title>b</title></item></channel></rss>"
ATOM = b"<?xml version='1.0'?><feed xmlns='http://www.w3.org/2005/Atom'><entry><title>a</title></entry></feed>"
EMPTY = b"<?xml version='1.0'?><rss version='2.0'><channel><title>t</title></channel></rss>"


def spec(id_, access="rss", status="active", cfg=None):
    return SourceSpec(
        id=id_,
        name=id_,
        domain="x.io",
        family="press",
        authority="press",
        access=access,
        provider="rss",
        config=cfg or {"feeds": [f"https://x.io/{id_}"]},
        min_interval_s=900,
        status=status,
        verified="2026-10-14",
    )


def client(handler):
    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


async def test_rss_atom_and_empty_counts():
    def h(req):
        body = {"/rss": RSS, "/atom": ATOM, "/empty": EMPTY}[req.url.path]
        return httpx.Response(200, content=body)

    async with client(h) as c:
        res = [await vs.check_source(c, spec(n)) for n in ("rss", "atom", "empty")]
    assert [(r.status, r.n_items) for r in res] == [("ok", 2), ("ok", 1), ("ok", 0)]


async def test_http_error_and_not_a_feed():
    def h(req):
        if req.url.path == "/bad":
            return httpx.Response(500)
        return httpx.Response(200, content=b"<html><body>hi</body></html>")

    async with client(h) as c:
        bad = await vs.check_source(c, spec("bad"))
        html = await vs.check_source(c, spec("html"))
    assert bad.status == "error" and "500" in bad.error
    assert html.status == "error" and "feed" in html.error


async def test_api_json_shapes():
    def h(req):
        return httpx.Response(200, json={"message": {"items": [1, 2, 3]}})

    s = spec("api", access="api", cfg={"url": "https://x.io/api", "expect": "message.items"})
    async with client(h) as c:
        r = await vs.check_source(c, s)
    assert (r.status, r.n_items) == ("ok", 3)


async def test_exit_code_only_active_failures(capsys):
    def h(req):
        return httpx.Response(404)

    async with client(h) as c:
        assert await vs.run([spec("a", status="disabled")], c) == 0
        assert await vs.run([spec("b")], c) == 1
    out = capsys.readouterr().out
    assert "id | status | n_items | error" in out and "b" in out
