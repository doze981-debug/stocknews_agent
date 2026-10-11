from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from newsagent.common.db import repository as repo
from newsagent.contracts.config import (
    DigestConfig,
    TenantConfig,
    TopicConfig,
    TopicsConfig,
)
from newsagent.contracts.events import EnrichedArticle, RawArticle
from newsagent.sink_digest.service import DigestBuilder

pytestmark = pytest.mark.integration

NOW = datetime(2026, 10, 10, 7, 0, 42, tzinfo=UTC)
WEND = datetime(2026, 10, 10, 7, 0, tzinfo=UTC)
PROMPT_DIR = Path("prompts")


def make_config(channels=("email:me", "telegram:me"), digest=True) -> TopicsConfig:
    def topic(tid, desc):
        return TopicConfig(
            id=tid,
            tenant="ten",
            description=desc,
            queries=["q"],
            languages=["en"],
            schedule="*/15 * * * *",
            alert_threshold=0.85,
            alerts_per_hour=5,
            digest_min_relevance=0.5,
        )

    return TopicsConfig(
        tenants=[
            TenantConfig(
                id="ten",
                alert_channels=[],
                digest=DigestConfig(cron="0 7 * * *", tz="UTC", channels=list(channels))
                if digest
                else None,
            )
        ],
        topics=[topic("t1", "Topic one"), topic("t2", "Topic two")],
    )


class FakeNotifier:
    def __init__(self, fail=False) -> None:
        self.sent: list[tuple[str, str, str, str | None]] = []
        self.fail = fail

    async def send(self, channel, subject, text, html=None):
        if self.fail:
            raise RuntimeError("down")
        self.sent.append((channel, subject, text, html))


class FakeLlm:
    def __init__(self, result="Neutral summary.") -> None:
        self.calls: list[tuple[Path, dict]] = []
        self.result = result

    async def summarize(self, prompt_path, variables):
        self.calls.append((prompt_path, variables))
        return self.result


class FakeBudget:
    def __init__(self, ok=True) -> None:
        self.ok = ok
        self.asked: list[str] = []

    async def allows(self, priority):
        self.asked.append(priority)
        return self.ok


async def seed(
    engine,
    aid,
    topics,
    ingested,
    *,
    relevance=None,
    canonical=True,
    cluster=None,
    title=None,
    summary="sum",
):
    r = RawArticle(
        article_id=aid,
        topic_ids=topics,
        provider="rss",
        source_domain="example.com",
        url=f"https://example.com/{aid}",
        title=title or f"title {aid}",
        summary=summary,
        published_at=ingested,
        ingested_at=ingested,
        provider_payload={},
    )
    e = EnrichedArticle(
        raw=r,
        cluster_id=cluster or f"c-{aid}",
        is_canonical=canonical,
        lang="en",
        body_text="b",
        entities=[],
        relevance=relevance if relevance is not None else {t: 0.8 for t in topics},
        sentiment=0.1,
        enrichment_version="v1",
        enriched_at=ingested,
    )
    async with engine.begin() as c:
        await repo.insert_article(c, r)
        await repo.insert_cluster(c, aid, e.cluster_id, e.is_canonical, ingested)
        await repo.insert_enrichment(c, e)


def builder(
    engine, tmp_path, *, llm=None, budget=None, notifier=None, clock=None, lag=0, **kw
) -> DigestBuilder:
    return DigestBuilder(
        engine,
        make_config(**kw),
        llm,
        budget or FakeBudget(),
        notifier or FakeNotifier(),
        tmp_path,
        clock=clock or (lambda: NOW),
        prompts_dir=PROMPT_DIR,
        lag_minutes=lag,
    )


async def test_digest_groups_by_topic_with_source_count(engine, conn, tmp_path):
    await conn.commit()
    h = timedelta(hours=1)
    await seed(engine, "a1", ["t1"], WEND - h, relevance={"t1": 0.7}, cluster="cx")
    await seed(
        engine, "a2", ["t1"], WEND - 2 * h, relevance={"t1": 0.9}, canonical=False, cluster="cx"
    )
    await seed(engine, "a3", ["t1"], WEND - 3 * h, relevance={"t1": 0.95}, cluster="cy")
    await seed(engine, "a4", ["t2"], WEND - h, relevance={"t2": 0.6})
    llm = FakeLlm()
    d = await builder(engine, tmp_path, llm=llm).build("ten")
    assert d is not None
    assert d.digest_id == "ten:202610100700"
    assert d.n_items == 3
    md = d.markdown
    assert md.index("Topic one") < md.index("Topic two")
    # ranked by relevance desc within topic: a3 (0.95) before a1 (0.7)
    assert md.index("title a3") < md.index("title a1") < md.index("title a4")
    assert "0.95" in md and "0.70" in md
    assert "2 fonti" in md  # cluster cx has two members
    assert "1 fonti" in md
    assert "Neutral summary." in md
    assert len(llm.calls) == 2
    path, variables = llm.calls[0]
    assert path == PROMPT_DIR / "digest_v1.md"
    assert variables["topic"] == "Topic one"
    assert variables["items"].startswith("- title a3 — sum")


async def test_window_from_last_delivery(engine, conn, tmp_path):
    await conn.commit()
    last = WEND - timedelta(hours=3)
    async with engine.begin() as c:
        await repo.record_delivery(
            c, "digest", "ten:old", "ten", "sent", {"window_end": last.isoformat()}
        )
    await seed(engine, "old", ["t1"], last - timedelta(minutes=1))
    await seed(engine, "new", ["t1"], last + timedelta(minutes=1))
    d = await builder(engine, tmp_path).build("ten")
    assert d is not None
    assert "title new" in d.markdown and "title old" not in d.markdown


async def test_default_window_is_24h(engine, conn, tmp_path):
    await conn.commit()
    await seed(engine, "in", ["t1"], WEND - timedelta(hours=23))
    await seed(engine, "out", ["t1"], WEND - timedelta(hours=25))
    d = await builder(engine, tmp_path).build("ten")
    assert d is not None
    assert "title in" in d.markdown and "title out" not in d.markdown


async def test_excludes_non_canonical_and_low_relevance(engine, conn, tmp_path):
    await conn.commit()
    h = timedelta(hours=1)
    await seed(engine, "ok", ["t1"], WEND - h, relevance={"t1": 0.9})
    await seed(engine, "dup", ["t1"], WEND - h, relevance={"t1": 0.9}, canonical=False)
    await seed(engine, "low", ["t1"], WEND - h, relevance={"t1": 0.2})
    await seed(engine, "future", ["t1"], WEND + h, relevance={"t1": 0.9})
    d = await builder(engine, tmp_path).build("ten")
    assert d is not None
    assert "title ok" in d.markdown
    for gone in ("title dup", "title low", "title future"):
        assert gone not in d.markdown
    assert d.n_items == 1


async def test_top_10_per_topic(engine, conn, tmp_path):
    await conn.commit()
    for i in range(12):
        await seed(
            engine, f"r{i:02d}", ["t1"], WEND - timedelta(hours=1), relevance={"t1": 0.5 + i / 100}
        )
    d = await builder(engine, tmp_path).build("ten")
    assert d is not None and d.n_items == 10
    assert "title r11" in d.markdown and "title r00" not in d.markdown


async def test_html_escapes_titles(engine, conn, tmp_path):
    await conn.commit()
    await seed(engine, "x", ["t1"], WEND - timedelta(hours=1), title="<script>alert(1)</script>")
    d = await builder(engine, tmp_path).build("ten")
    assert d is not None
    assert "&lt;script&gt;" in d.html
    assert "<script>" not in d.html
    assert "<script>" in d.markdown  # markdown is not HTML-escaped


async def test_writes_files(engine, conn, tmp_path):
    await conn.commit()
    await seed(engine, "x", ["t1"], WEND - timedelta(hours=1))
    d = await builder(engine, tmp_path).build("ten")
    assert d is not None
    names = sorted(p.name for p in d.paths)
    assert names == ["2026-10-10_0700.html", "2026-10-10_0700.md"]
    assert all(p.parent == tmp_path / "ten" and p.exists() for p in d.paths)
    assert (tmp_path / "ten" / "2026-10-10_0700.md").read_text() == d.markdown


async def test_no_items_returns_none(engine, conn, tmp_path):
    await conn.commit()
    n = FakeNotifier()
    b = builder(engine, tmp_path, notifier=n)
    assert await b.build("ten") is None
    assert await b.run_and_send("ten") is False
    assert n.sent == []
    assert list(tmp_path.iterdir()) == []


async def test_run_and_send_idempotent(engine, conn, tmp_path):
    await conn.commit()
    await seed(engine, "x", ["t1"], WEND - timedelta(hours=1))
    n = FakeNotifier()
    b = builder(engine, tmp_path, notifier=n)
    assert await b.run_and_send("ten") is True
    assert [s[0] for s in n.sent] == ["email:me", "telegram:me"]
    email, telegram = n.sent
    assert email[1] == "News digest ten 2026-10-10"
    assert email[3] is not None and "<html" in email[3].lower()
    assert email[2] == telegram[2] and "title x" in telegram[2]
    async with engine.connect() as c:
        assert await repo.was_delivered(c, "digest", "ten:202610100700", "ten")
    assert await b.run_and_send("ten") is False
    assert len(n.sent) == 2


async def test_send_failure_raises_and_not_recorded(engine, conn, tmp_path):
    await conn.commit()
    await seed(engine, "x", ["t1"], WEND - timedelta(hours=1))
    b = builder(engine, tmp_path, notifier=FakeNotifier(fail=True))
    with pytest.raises(RuntimeError):
        await b.run_and_send("ten")
    async with engine.connect() as c:
        assert not await repo.was_delivered(c, "digest", "ten:202610100700", "ten")


async def test_tenant_without_digest_config(engine, conn, tmp_path):
    n = FakeNotifier()
    b = builder(engine, tmp_path, notifier=n, digest=False)
    assert await b.run_and_send("ten") is False
    assert n.sent == []


async def test_no_summary_when_budget_exhausted(engine, conn, tmp_path):
    await conn.commit()
    await seed(engine, "x", ["t1"], WEND - timedelta(hours=1))
    llm = FakeLlm()
    budget = FakeBudget(ok=False)
    d = await builder(engine, tmp_path, llm=llm, budget=budget).build("ten")
    assert d is not None
    assert llm.calls == []
    assert budget.asked == ["normal"]
    assert "title x" in d.markdown and "Neutral summary." not in d.markdown


async def test_llm_failure_gives_section_without_summary(engine, conn, tmp_path):
    await conn.commit()
    await seed(engine, "x", ["t1"], WEND - timedelta(hours=1))
    d = await builder(engine, tmp_path, llm=FakeLlm(result=None)).build("ten")
    assert d is not None and "title x" in d.markdown


async def test_real_enricher_with_mock_llm_and_braces(engine, conn, tmp_path, redis):
    from newsagent.common.budget import LlmBudget
    from newsagent.enricher.llm import LlmEnricher

    await conn.commit()
    await seed(engine, "x", ["t1"], WEND - timedelta(hours=1), title="Fed {rate} cut")
    budget = LlmBudget(redis, 2.0)
    prompts = Path(__file__).resolve().parents[3] / "config" / "prompts"
    llm = LlmEnricher(
        "openai/gpt-4o-mini", None, prompts / "digest_v1.md", budget, mock_response="Mock."
    )
    b = DigestBuilder(
        engine,
        make_config(),
        llm,
        budget,
        FakeNotifier(),
        tmp_path,
        clock=lambda: NOW,
        prompts_dir=prompts,
        lag_minutes=0,
    )
    d = await b.build("ten")
    assert d is not None and "Mock." in d.markdown


async def test_window_end_uses_lag(engine, conn, tmp_path):
    await conn.commit()
    await seed(engine, "in", ["t1"], WEND - timedelta(minutes=16))
    await seed(engine, "late", ["t1"], WEND - timedelta(minutes=5))
    d = await builder(engine, tmp_path, lag=15).build("ten")
    assert d is not None
    assert d.digest_id == "ten:202610100645"
    assert "title in" in d.markdown and "title late" not in d.markdown


async def test_delivery_records_window_end(engine, conn, tmp_path):
    await conn.commit()
    await seed(engine, "x", ["t1"], WEND - timedelta(hours=1))
    assert await builder(engine, tmp_path).run_and_send("ten") is True
    async with engine.connect() as c:
        detail = await repo.last_delivery_detail(c, "digest", "ten")
    assert detail is not None and detail["n_items"] == 1
    assert datetime.fromisoformat(detail["window_end"]) == WEND


async def test_boundary_article_in_exactly_one_digest(engine, conn, tmp_path):
    await conn.commit()
    clock = {"now": NOW}
    b = builder(engine, tmp_path, clock=lambda: clock["now"], lag=0, notifier=FakeNotifier())
    await seed(engine, "before", ["t1"], WEND - timedelta(hours=1))
    # ingested in the seconds between window_end and the actual delivery of digest 1
    await seed(engine, "edge", ["t1"], WEND + timedelta(seconds=30))
    await seed(engine, "exact", ["t1"], WEND)
    assert await b.run_and_send("ten") is True  # digest 1 (window_end 07:00)
    clock["now"] = NOW + timedelta(hours=24)
    d2 = await b.build("ten")
    assert d2 is not None
    assert "title edge" in d2.markdown
    assert "title exact" not in d2.markdown  # already in digest 1
    assert "title before" not in d2.markdown
    first = (tmp_path / "ten" / "2026-10-10_0700.md").read_text()
    assert "title exact" in first and "title edge" not in first


async def test_enrichment_after_window_end_is_visible(engine, conn, tmp_path):
    """Ingested before window_end, enriched between window_end and the query: not lost."""
    await conn.commit()
    clock = {"now": NOW}
    b = builder(engine, tmp_path, clock=lambda: clock["now"])
    ing = WEND - timedelta(minutes=10)
    r = RawArticle(
        article_id="late",
        topic_ids=["t1"],
        provider="rss",
        source_domain="example.com",
        url="https://example.com/late",
        title="title late",
        summary="sum",
        published_at=ing,
        ingested_at=ing,
        provider_payload={},
    )
    e = EnrichedArticle(
        raw=r,
        cluster_id="c-late",
        is_canonical=True,
        lang="en",
        body_text="b",
        entities=[],
        relevance={"t1": 0.9},
        sentiment=0.0,
        enrichment_version="v1",
        enriched_at=WEND + timedelta(seconds=5),  # after window_end, before the query
    )
    async with engine.begin() as c:
        await repo.insert_article(c, r)
        await repo.insert_cluster(c, "late", "c-late", True, ing)
        await repo.insert_enrichment(c, e)
    assert await b.run_and_send("ten") is True
    assert "title late" in (tmp_path / "ten" / "2026-10-10_0700.md").read_text()
    # the next digest starts after window_end: no duplicate
    clock["now"] = NOW + timedelta(hours=24)
    assert await b.build("ten") is None


def test_cli_once_requires_tenant():
    from newsagent.sink_digest.__main__ import parse_args

    with pytest.raises(SystemExit):
        parse_args(["--once"])
    assert parse_args(["--once", "--tenant", "me"]).tenant == "me"
