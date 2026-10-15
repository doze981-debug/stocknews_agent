import pytest
from newsagent.admin.__main__ import main
from newsagent.common import auth
from newsagent.common.db import topics_repo as tr
from newsagent.common.settings import get_settings
from newsagent.contracts.events import TopicEvent
from sqlalchemy import text

pytestmark = pytest.mark.integration

KEY = "nsa_" + "k" * 30


@pytest.fixture(autouse=True)
def _env(monkeypatch, pg_url, redis_url, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("DATABASE_URL", pg_url)
    monkeypatch.setenv("REDIS_URL", redis_url)
    monkeypatch.delenv("ADMIN_API_KEY", raising=False)
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


@pytest.fixture(autouse=True)
async def _empty(conn):
    return conn


async def test_bootstrap_creates_admin_once(engine, monkeypatch):
    monkeypatch.setenv("ADMIN_API_KEY", KEY)
    get_settings.cache_clear()
    assert await main(["bootstrap"]) == 0
    assert await main(["bootstrap"]) == 0
    async with engine.connect() as c:
        assert await tr.count_users(c) == 1
        u = await tr.get_user_by_key_hash(c, auth.hash_key(KEY))
    assert u is not None and u.email == "admin@local" and u.role == "admin"


async def test_bootstrap_noop_without_key_and_rejects_weak_key(engine, monkeypatch, capsys):
    assert await main(["bootstrap"]) == 0
    monkeypatch.setenv("ADMIN_API_KEY", "short")
    get_settings.cache_clear()
    assert await main(["bootstrap"]) == 1
    assert "nsa_" in capsys.readouterr().err
    async with engine.connect() as c:
        assert await tr.count_users(c) == 0


async def test_create_key_lookup_by_hash(engine, capsys):
    assert await main(["create-user", "--email", "a@x.io"]) == 0
    assert await main(["create-user", "--email", "a@x.io"]) == 0  # idempotent
    capsys.readouterr()
    assert await main(["create-key", "--email", "a@x.io"]) == 0
    out = capsys.readouterr().out
    key = out.strip()
    assert out == key + "\n" and key.startswith("nsa_")
    async with engine.connect() as c:
        u = await tr.get_user_by_key_hash(c, auth.hash_key(key))
        n = (await c.execute(text("select count(*) from users"))).scalar_one()
    assert u is not None and u.email == "a@x.io" and u.role == "user" and n == 1


async def test_create_user_admin_role_and_errors(engine, capsys):
    assert await main(["create-user", "--email", "b@x.io", "--role", "admin"]) == 0
    async with engine.connect() as c:
        row = (await c.execute(text("select role from users where email='b@x.io'"))).scalar_one()
    assert row == "admin"
    assert await main(["create-key", "--email", "nobody@x.io"]) == 1
    assert (
        await main(
            ["add-channel", "--email", "nobody@x.io", "--kind", "email", "--address", "a@b.c"]
        )
        == 1
    )
    with pytest.raises(SystemExit) as e:
        await main(["add-channel", "--email", "b@x.io", "--kind", "sms", "--address", "1"])
    assert e.value.code == 2


async def test_add_channel_idempotent(engine):
    await main(["create-user", "--email", "c@x.io"])
    for _ in range(2):
        assert (
            await main(
                ["add-channel", "--email", "c@x.io", "--kind", "telegram", "--address", "123"]
            )
            == 0
        )
    async with engine.connect() as c:
        uid = (await c.execute(text("select id from users where email='c@x.io'"))).scalar_one()
        assert await tr.list_channels(c, uid) == [("telegram", "123")]


async def test_add_channel_publishes_channels_changed(engine, redis):
    await main(["create-user", "--email", "d@x.io"])
    assert (
        await main(["add-channel", "--email", "d@x.io", "--kind", "email", "--address", "d@x.io"])
        == 0
    )
    async with engine.connect() as c:
        uid = (await c.execute(text("select id from users where email='d@x.io'"))).scalar_one()
    evs = [TopicEvent.model_validate_json(f["data"]) for _, f in await redis.xrange("news.topics")]
    assert [(e.op, e.owner_id, e.topic_id) for e in evs] == [("channels_changed", str(uid), None)]
