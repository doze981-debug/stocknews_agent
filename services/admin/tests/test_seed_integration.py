from pathlib import Path

import pytest
from newsagent.admin.__main__ import main
from newsagent.common.db import topics_repo as tr
from newsagent.common.settings import get_settings
from newsagent.contracts.topics import load_sources_seed

pytestmark = pytest.mark.integration

SEED = Path(__file__).resolve().parents[3] / "config" / "sources_seed.yaml"


@pytest.fixture(autouse=True)
def _env(monkeypatch, pg_url):
    monkeypatch.setenv("DATABASE_URL", pg_url)
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


@pytest.fixture(autouse=True)
async def _empty(conn):
    return conn


async def test_seed_sources_idempotent(engine):
    expected = len(load_sources_seed(SEED))
    assert await main(["seed-sources"]) == 0
    assert await main(["seed-sources"]) == 0
    async with engine.connect() as c:
        rows = await tr.list_sources(c)
    assert len(rows) == expected
    assert {r.id for r in rows} == {s.id for s in load_sources_seed(SEED)}
    assert all(r.status in {"active", "disabled"} for r in rows)


async def test_seed_sources_custom_file_and_errors(engine, tmp_path, capsys):
    f = tmp_path / "s.yaml"
    f.write_text(
        "- {id: x-1, name: X, domain: x.io, family: press, authority: press, access: rss,\n"
        "   provider: rss, config: {feeds: ['https://x.io/f']}, min_interval_s: 900,\n"
        "   verified: '2026-10-14'}\n"
    )
    assert await main(["seed-sources", "--file", str(f)]) == 0
    async with engine.connect() as c:
        assert [r.id for r in await tr.list_sources(c)] == ["x-1"]
    assert await main(["seed-sources", "--file", str(tmp_path / "missing.yaml")]) == 1
    assert "error" in capsys.readouterr().err
