import pytest
from newsagent.admin import import_yaml as iy
from newsagent.admin.__main__ import main
from newsagent.common import netguard
from newsagent.common.db import topics_repo as tr
from newsagent.common.settings import get_settings, utcnow
from sqlalchemy import text

pytestmark = pytest.mark.integration

YAML = """
defaults: {languages: [en, it]}
tenants:
  - id: me
    alert_channels: [telegram:me]
    digest: {cron: "0 7 * * *", tz: Europe/Rome, channels: [email:me]}
  - id: quiet
topics:
  - id: fed-rates
    tenant: me
    description: "Politica monetaria Fed e tassi USA"
    trusted_domains: [federalreserve.gov]
    queries: ["Federal Reserve", "FOMC", "Powell"]
    keywords_must_any: ["fed", "fomc", "rate", "tassi"]
    entities: [SPY, TLT]
    providers:
      rss:
        feeds: [https://www.federalreserve.gov/feeds/press_all.xml, "http://rsshub:1200/x"]
      gdelt: {timespan: "1h"}
      finnhub: {category: general}
  - id: "Solar Power!"
    tenant: quiet
    description: "Solar energy market news"
    queries: ["solar"]
    providers: {rss: {google_news: true}}
"""


@pytest.fixture(autouse=True)
def _env(monkeypatch, pg_url, redis_url):
    monkeypatch.setenv("DATABASE_URL", pg_url)
    monkeypatch.setenv("REDIS_URL", redis_url)
    monkeypatch.setenv("TELEGRAM_CHATS", '{"me": "123"}')
    monkeypatch.setenv("EMAIL_RECIPIENTS", '{"me": "me@example.com"}')
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


@pytest.fixture(autouse=True)
def _no_dns(monkeypatch):
    async def fake(host, port, allow, internal=frozenset()):
        return ["93.184.216.34"]

    monkeypatch.setattr(netguard, "resolve_public", fake)


@pytest.fixture(autouse=True)
async def _empty(conn):
    return conn


@pytest.fixture
async def owner(engine):
    assert await main(["create-user", "--email", "o@x.io"]) == 0
    async with engine.connect() as c:
        return await tr.get_user_by_email(c, "o@x.io")


@pytest.fixture
def yml(tmp_path):
    f = tmp_path / "topics.yaml"
    f.write_text(YAML)
    return str(f)


async def test_import_creates_topics_profiles_sources(engine, owner, yml, redis):
    assert await main(["import-yaml", yml, "--owner", "o@x.io"]) == 0
    async with engine.connect() as c:
        fed = await tr.get_topic(c, "fed-rates", owner_id=owner.id)
        solar = await tr.get_topic(c, "solar-power", owner_id=owner.id)
        prof = await tr.get_active_profile(c, "fed-rates")
        sprof = await tr.get_active_profile(c, "solar-power")
        srcs = [s for s in await tr.list_sources(c) if s.id.startswith("imp-")]
    assert fed.status == "active"
    assert fed.report_every == "cron:0 7 * * *" and fed.report_tz == "Europe/Rome"
    assert fed.alerts_enabled and fed.next_query_fetch_at and fed.next_report_at
    assert fed.active_profile_version == 1
    assert solar.report_every == "1d" and not solar.alerts_enabled
    assert prof.created_by == "import"
    assert prof.profile.queries["en"] == ["Federal Reserve", "FOMC", "Powell"]
    assert prof.profile.search_providers == ["gdelt", "finnhub"]
    assert prof.profile.entities == ["SPY", "TLT"]
    assert prof.profile.trusted_domains == ["federalreserve.gov"]
    assert len(prof.profile.source_ids) == 2
    assert sprof.profile.search_providers == ["google_news"]
    assert len(sprof.profile.queries["en"]) >= 3 and len(sprof.profile.keywords_must_any) >= 5
    assert len(srcs) == 2
    assert {(s.created_by, s.family, s.authority) for s in srcs} == {("user", "press", "press")}
    assert len(await redis.xrange("news.topics")) == 2


async def test_import_idempotent(engine, owner, yml, redis, capsys):
    assert await main(["import-yaml", yml, "--owner", "o@x.io"]) == 0
    assert await main(["import-yaml", yml, "--owner", "o@x.io"]) == 0
    assert "skip fed-rates" in capsys.readouterr().err
    async with engine.connect() as c:
        assert len(await tr.list_topics(c, owner_id=owner.id)) == 2
        prof = await tr.get_active_profile(c, "fed-rates")
    assert prof.version == 1
    assert len(await redis.xrange("news.topics")) == 2


async def test_import_channels(engine, owner, yml):
    assert await main(["import-yaml", yml, "--owner", "o@x.io"]) == 0
    async with engine.connect() as c:
        chans = await tr.get_channels(c, owner.id)
    assert {(x["kind"], x["address"], x["verified"]) for x in chans} == {
        ("telegram", "123", True),
        ("email", "me@example.com", True),
    }


async def test_import_errors(engine, owner, yml, tmp_path, capsys):
    assert await main(["import-yaml", yml, "--owner", "nobody@x.io"]) == 1
    assert await main(["import-yaml", str(tmp_path / "no.yaml"), "--owner", "o@x.io"]) == 1
    async with engine.begin() as conn:  # an id already taken by another user is an error
        other = await tr.create_user(conn, "other@x.io")
        await tr.insert_topic(
            conn,
            tr.TopicRow(
                id="fed-rates",
                owner_id=other.id,
                subject="taken",
                status="active",
                report_every="1d",
                fetch_every_s=900,
                created_at=utcnow(),
                updated_at=utcnow(),
            ),
        )
    assert await main(["import-yaml", yml, "--owner", "o@x.io"]) == 1
    assert "belongs to another user" in capsys.readouterr().err
    async with engine.connect() as c:
        assert await tr.get_topic(c, "solar-power", owner_id=owner.id) is not None


async def _counts(engine):
    async with engine.connect() as c:
        out = []
        for t in ("sources", "topic_sources", "user_channels", "topic_profiles", "topics"):
            out.append((await c.execute(text(f"select count(*) from {t}"))).scalar_one())
        return tuple(out)


async def test_second_run_leaves_counts_unchanged(engine, owner, yml):
    assert await main(["import-yaml", yml, "--owner", "o@x.io"]) == 0
    first = await _counts(engine)
    assert first[0] >= 2 and first[1] >= 2 and first[2] == 2
    assert await main(["import-yaml", yml, "--owner", "o@x.io"]) == 0
    assert await _counts(engine) == first


def _one_topic(tenant_block: str, extra: str = "") -> str:
    return (
        "tenants:\n" + tenant_block + "topics:\n  - id: t1\n    tenant: me\n"
        "    description: Some topic about batteries\n    queries: [batteries]\n" + extra
    )


async def test_no_digest_with_alerts(engine, owner, tmp_path):
    f = tmp_path / "t.yaml"
    f.write_text(_one_topic("  - id: me\n    alert_channels: [telegram:me]\n"))
    assert await main(["import-yaml", str(f), "--owner", "o@x.io"]) == 0
    async with engine.connect() as c:
        t = await tr.get_topic(c, "t1", owner_id=owner.id)
    assert t.report_every == "1d" and t.alerts_enabled


async def test_sub_15m_cron_falls_back_to_daily(engine, owner, tmp_path, capsys):
    f = tmp_path / "t.yaml"
    f.write_text(
        _one_topic("  - id: me\n    digest: {cron: '*/5 * * * *', tz: UTC, channels: [email:me]}\n")
    )
    assert await main(["import-yaml", str(f), "--owner", "o@x.io"]) == 0
    async with engine.connect() as c:
        t = await tr.get_topic(c, "t1", owner_id=owner.id)
    assert (t.report_every, t.report_tz) == ("1d", "UTC")
    assert "more often than 15m" in capsys.readouterr().err


async def test_padding_is_deterministic():
    import pathlib
    import tempfile

    from newsagent.contracts.config import load_topics

    with tempfile.TemporaryDirectory() as d:
        f = pathlib.Path(d) / "t.yaml"
        f.write_text(_one_topic("  - id: me\n"))
        t = load_topics(f).topics[0]
    a, b = iy.map_profile(t, []), iy.map_profile(t, [])
    assert a == b
    assert len(a.queries["en"]) == 3 and len(a.keywords_must_any) >= 5


async def test_blocked_feed_warns_but_imports(engine, owner, tmp_path, capsys):
    f = tmp_path / "t.yaml"
    f.write_text(
        _one_topic(
            "  - id: me\n",
            "    providers: {rss: {feeds: ['http://127.0.0.1/feed', 'http://169.254.169.254/x',"
            " 'https://ok.example/feed']}}\n",
        )
    )
    assert await main(["import-yaml", str(f), "--owner", "o@x.io"]) == 0
    err = capsys.readouterr().err
    assert err.count("would be blocked by netguard") == 2
    assert "2 warnings" in err
    assert (await _counts(engine))[0] == 3


async def test_tenant_filter_and_multi_tenant_warning(engine, owner, yml, capsys):
    assert await main(["import-yaml", yml, "--owner", "o@x.io"]) == 0
    assert "use --tenant" in capsys.readouterr().err
    assert await main(["import-yaml", yml, "--owner", "o@x.io", "--tenant", "quiet"]) == 0
    assert "use --tenant" not in capsys.readouterr().err
    assert await main(["import-yaml", yml, "--owner", "o@x.io", "--tenant", "nope"]) == 1


async def test_tenant_filter_imports_only_that_tenant(engine, owner, yml):
    assert await main(["import-yaml", yml, "--owner", "o@x.io", "--tenant", "me"]) == 0
    async with engine.connect() as c:
        ids = [t.id for t in await tr.list_topics(c, owner_id=owner.id)]
    assert ids == ["fed-rates"]


async def test_channel_failure_exits_1_but_publishes(engine, owner, yml, redis, monkeypatch):
    async def boom(*a, **k):
        raise RuntimeError("db down")

    monkeypatch.setattr(iy, "_import_channels", boom)
    assert await main(["import-yaml", yml, "--owner", "o@x.io"]) == 1
    assert len(await redis.xrange("news.topics")) == 2
    async with engine.connect() as c:
        assert len(await tr.list_topics(c, owner_id=owner.id)) == 2


async def test_truncation_warnings(engine, owner, tmp_path, capsys):
    f = tmp_path / "t.yaml"
    kws = ", ".join(f"kword{i}" for i in range(25))
    ents = ", ".join(f"T{i}" for i in range(12))
    f.write_text(
        _one_topic("  - id: me\n", f"    keywords_must_any: [{kws}]\n    entities: [{ents}]\n")
    )
    assert await main(["import-yaml", str(f), "--owner", "o@x.io"]) == 0
    err = capsys.readouterr().err
    assert "keywords truncated" in err and "entities truncated" in err


async def test_rsshub_feed_not_warned_but_rsshub_meta_route_is(engine, owner, tmp_path, capsys):
    f = tmp_path / "t.yaml"
    f.write_text(
        _one_topic(
            "  - id: me\n",
            "    providers: {rss: {feeds: ['http://rsshub:1200/reuters/world/us',"
            " 'http://rsshub:1200/rsshub/transform/html/x']}}\n",
        )
    )
    assert await main(["import-yaml", str(f), "--owner", "o@x.io"]) == 0
    err = capsys.readouterr().err
    assert err.count("would be blocked by netguard") == 1
    assert "internal_path" in err
