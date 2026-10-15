import pytest
from newsagent.admin.__main__ import main
from newsagent.common.db import topics_repo as tr
from newsagent.common.settings import get_settings, utcnow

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
