import pytest
from newsagent.common.urls import article_id_for, canonicalize_url, source_domain


@pytest.mark.parametrize(
    "a,b",
    [
        (
            "HTTPS://WWW.Example.com/a/?utm_source=x&b=2&a=1#frag",
            "https://example.com/a?a=1&b=2",
        ),
        ("https://example.com/a/", "https://example.com/a"),
        ("https://example.com/?fbclid=1&gclid=2&ref=tw", "https://example.com/"),
        ("https://example.com/path?q=caffè", "https://example.com/path?q=caff%C3%A8"),
        ("http://example.com:80/x", "http://example.com/x"),
        ("https://example.com:443/x", "https://example.com/x"),
        ("https://example.com:8443/x", "https://example.com:8443/x"),
        ("https://example.com/x?k=&a=1", "https://example.com/x?a=1&k="),
        ("https://example.com/x?t=2&t=1&a=0", "https://example.com/x?a=0&t=2&t=1"),
    ],
)
def test_canonicalize(a, b):
    assert canonicalize_url(a) == b


def test_root_keeps_slash():
    assert canonicalize_url("https://example.com") == "https://example.com/"


def test_article_id_stable():
    a = article_id_for("https://example.com/a")
    assert a == article_id_for("https://example.com/a")
    assert len(a) == 32
    assert a != article_id_for("https://example.com/b")


def test_source_domain():
    assert source_domain("https://www.Example.com/a") == "example.com"
    assert source_domain("https://news.example.com/a") == "news.example.com"


@pytest.mark.parametrize("bad", ["ftp://x", "javascript:alert(1)", "notaurl", "http:///path"])
def test_rejects_non_http(bad):
    with pytest.raises(ValueError):
        canonicalize_url(bad)


def test_very_long_url():
    url = "https://example.com/" + "a" * 5000
    assert canonicalize_url(url).startswith("https://example.com/aaa")
