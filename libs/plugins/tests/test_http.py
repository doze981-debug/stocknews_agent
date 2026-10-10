import httpx
import pytest
import respx
from newsagent.plugins import http as http_mod
from newsagent.plugins.http import get_with_retry
from newsagent.plugins.provider import ProviderError
from tenacity import wait_none

URL = "https://api.example.com/v1/news"


@pytest.fixture(autouse=True)
def _no_sleep(monkeypatch):
    monkeypatch.setattr(http_mod, "_wait", wait_none())


@respx.mock
async def test_retry_on_503_then_ok():
    route = respx.get(URL).mock(
        side_effect=[httpx.Response(503), httpx.Response(503), httpx.Response(200, json={"ok": 1})]
    )
    async with httpx.AsyncClient() as c:
        r = await get_with_retry(c, URL, params={"token": "secret"})
    assert r.status_code == 200
    assert route.call_count == 3


@respx.mock
async def test_no_retry_on_404():
    route = respx.get(URL).mock(return_value=httpx.Response(404))
    async with httpx.AsyncClient() as c:
        with pytest.raises(ProviderError) as ei:
            await get_with_retry(c, URL, params={"token": "secret"})
    assert route.call_count == 1
    assert "404" in str(ei.value)
    assert "secret" not in str(ei.value)


@respx.mock
async def test_gives_up_after_4():
    route = respx.get(URL).mock(return_value=httpx.Response(500))
    async with httpx.AsyncClient() as c:
        with pytest.raises(ProviderError) as ei:
            await get_with_retry(c, URL)
    assert route.call_count == 4
    assert "500" in str(ei.value)


@respx.mock
async def test_retries_transport_errors():
    route = respx.get(URL).mock(side_effect=[httpx.ConnectError("boom"), httpx.Response(200)])
    async with httpx.AsyncClient() as c:
        r = await get_with_retry(c, URL)
    assert r.status_code == 200 and route.call_count == 2


@respx.mock
async def test_transport_error_exhausted():
    route = respx.get(URL).mock(side_effect=httpx.ConnectError("boom"))
    async with httpx.AsyncClient() as c:
        with pytest.raises(ProviderError):
            await get_with_retry(c, URL + "?k=v")
    assert route.call_count == 4
