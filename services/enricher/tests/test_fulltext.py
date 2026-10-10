import httpx
import respx
from newsagent.enricher.fulltext import detect_lang, fetch_fulltext

PARA = (
    "The Federal Reserve held interest rates steady on Wednesday, citing persistent "
    "inflation and a resilient labor market across the economy."
)
HTML = f"""<html><head><title>Fed holds</title></head><body>
<nav><a href="/">Home</a></nav>
<article><h1>Fed holds rates</h1><p>{PARA}</p>
<p>Officials signalled that no cuts are expected before the September meeting, as
policymakers want more evidence that price pressures are easing toward target.</p></article>
<footer>Copyright</footer></body></html>"""


@respx.mock
async def test_fulltext_extracts():
    respx.get("https://example.com/a").respond(200, html=HTML)
    async with httpx.AsyncClient() as http:
        text = await fetch_fulltext(http, "https://example.com/a")
    assert text is not None and "Federal Reserve held interest rates" in text


@respx.mock
async def test_fulltext_timeout_returns_none():
    respx.get("https://example.com/a").mock(side_effect=httpx.ConnectTimeout("t"))
    async with httpx.AsyncClient() as http:
        assert await fetch_fulltext(http, "https://example.com/a") is None


@respx.mock
async def test_fulltext_non_2xx_and_non_html_return_none():
    respx.get("https://example.com/404").respond(404, html=HTML)
    respx.get("https://example.com/pdf").respond(
        200, content=b"%PDF", headers={"content-type": "application/pdf"}
    )
    async with httpx.AsyncClient() as http:
        assert await fetch_fulltext(http, "https://example.com/404") is None
        assert await fetch_fulltext(http, "https://example.com/pdf") is None


@respx.mock
async def test_fulltext_follows_redirects():
    respx.get("https://example.com/r").respond(302, headers={"location": "https://example.com/a"})
    respx.get("https://example.com/a").respond(200, html=HTML)
    async with httpx.AsyncClient() as http:
        assert await fetch_fulltext(http, "https://example.com/r") is not None


def test_detect_lang_it_en():
    assert detect_lang("The central bank kept interest rates unchanged on Thursday.") == "en"
    assert detect_lang("La banca centrale ha lasciato invariati i tassi di interesse oggi.") == "it"


def test_detect_lang_short_is_none():
    assert detect_lang("  ciao come stai ") is None
    assert detect_lang("") is None
