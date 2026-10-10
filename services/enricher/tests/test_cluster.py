import fakeredis.aioredis
import pytest
from newsagent.common.metrics import DEDUP_NEAR
from newsagent.enricher.cluster import ClusterIndex

# Pair #1 (distance 0) and pair #3 (distance 3) from libs/common/tests/test_simhash.py.
NEAR_A = "Fed Holds Interest Rates Steady, Signals No Cuts Before September Meeting"
NEAR_B = "Fed holds interest rates steady: signals no cuts before the September meeting!"
D3_A = (
    "La Banca Centrale Europea lascia invariati i tassi di interesse, Lagarde: "
    "inflazione ancora sopra l'obiettivo nei prossimi mesi"
)
D3_B = (
    "La Banca Centrale Europea lascia invariati i tassi di interesse, Lagarde: "
    "inflazione ancora sopra l'obiettivo nei prossimi trimestri"
)
OTHER = "Apple unveils new iPhone with improved camera and longer battery life"


@pytest.fixture
async def redis():
    r = fakeredis.aioredis.FakeRedis(decode_responses=True)
    yield r
    await r.aclose()


async def test_first_is_canonical_second_joins(redis):
    idx = ClusterIndex(redis)
    before = DEDUP_NEAR._value.get()
    assert await idx.assign("a1", NEAR_A) == ("a1", True)
    assert await idx.assign("a2", NEAR_B) == ("a1", False)
    assert DEDUP_NEAR._value.get() == before + 1
    # a third member links to the same cluster
    assert await idx.assign("a3", NEAR_B) == ("a1", False)


async def test_distance_three_joins(redis):
    idx = ClusterIndex(redis)
    await idx.assign("b1", D3_A)
    assert await idx.assign("b2", D3_B) == ("b1", False)


async def test_different_news_new_cluster(redis):
    idx = ClusterIndex(redis)
    await idx.assign("a1", NEAR_A)
    assert await idx.assign("x1", OTHER) == ("x1", True)


async def test_emoji_title_canonical_not_registered(redis):
    idx = ClusterIndex(redis)
    assert await idx.assign("e1", "🔥🔥") == ("e1", True)
    assert await redis.keys("*") == []


async def test_idempotent_redelivery(redis):
    idx = ClusterIndex(redis)
    await idx.assign("a1", NEAR_A)
    assert await idx.assign("a2", NEAR_B) == ("a1", False)
    assert await idx.assign("a2", NEAR_B) == ("a1", False)
    assert await idx.assign("a1", NEAR_A) == ("a1", True)


async def test_ttl_set_on_keys(redis):
    idx = ClusterIndex(redis, window_s=172_800)
    await idx.assign("a1", NEAR_A)
    assert 0 < await redis.ttl("sh:a1") <= 172_800
    lsh = await redis.keys("lsh:*")
    assert len(lsh) == 4
    for k in lsh:
        assert 0 < await redis.ttl(k) <= 172_800


async def test_expired_candidate_skipped(redis):
    idx = ClusterIndex(redis)
    await idx.assign("a1", NEAR_A)
    await redis.delete("sh:a1")  # hash expired, band sets linger
    assert await idx.assign("a2", NEAR_B) == ("a2", True)
