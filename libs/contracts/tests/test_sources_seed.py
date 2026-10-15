import re
from pathlib import Path

import pytest
from newsagent.contracts.topics import SourceSpec, load_sources_seed

SEED = Path(__file__).resolve().parents[3] / "config" / "sources_seed.yaml"
FAMILIES = {"institution", "research", "press", "filing"}
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


@pytest.fixture(scope="module")
def seed() -> list[SourceSpec]:
    return load_sources_seed(SEED)


def test_seed_validates_against_sourcespec(seed):
    assert len(seed) >= 30
    ids = [s.id for s in seed]
    assert len(ids) == len(set(ids))
    for s in seed:
        assert s.verified and DATE_RE.match(s.verified), s.id
        assert re.fullmatch(r"[a-z0-9][a-z0-9-]*", s.id), s.id


def test_seed_covers_families_and_domains(seed):
    assert {s.family for s in seed} >= FAMILIES
    tags = {t for s in seed for t in s.tags}
    assert {"ai", "quant", "macro"} <= tags
    langs = {lang for s in seed for lang in s.languages}
    assert {"it", "en"} <= langs
    names = " ".join(s.id for s in seed)
    for needle in ("ecb", "fed", "bis", "esma", "quantocracy", "alpha", "arxiv", "edgar", "eurlex"):
        assert needle in names, needle


def test_seed_min_interval_defaults(seed):
    for s in seed:
        if s.family == "research":
            expected = 21600
        elif s.family == "institution" or s.family == "filing":
            expected = 1800
        elif s.access == "rss":
            expected = 900
        elif s.access == "sitemap":
            expected = 1800
        else:
            expected = 3600
        assert s.min_interval_s == expected, s.id


def test_seed_filing_sources_disabled_until_provider(seed):
    filings = [s for s in seed if s.family == "filing"]
    assert filings and all(s.status == "disabled" for s in filings)
    assert all(s.status == "active" for s in seed if s.family != "filing")


def test_seed_rss_entries_have_feed_url(seed):
    for s in seed:
        if s.access == "rss":
            feeds = s.config.get("feeds")
            assert feeds and all(u.startswith("http") for u in feeds), s.id
        else:
            assert (s.config.get("url") or s.config.get("feed_url", "")).startswith("http"), s.id
