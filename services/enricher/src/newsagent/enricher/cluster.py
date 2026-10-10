"""Near-duplicate clustering with SimHash + LSH on Redis."""

from newsagent.common.metrics import DEDUP_NEAR
from newsagent.common.simhash import bands, hamming, simhash64


class ClusterIndex:
    """Assigns articles to near-duplicate clusters (Hamming <= max_distance, 48 h window).

    Known limit (accepted for phase 1): two near-duplicates processed concurrently by two
    replicas may both be registered as canonical.
    """

    def __init__(self, redis, window_s: int = 172_800, max_distance: int = 3) -> None:
        self._r = redis
        self._window = window_s
        self._max = max_distance

    async def assign(self, article_id: str, title: str) -> tuple[str, bool]:
        h = simhash64(title)
        if h is None:
            return article_id, True

        existing = await self._r.hmget(f"sh:{article_id}", "cluster_id", "canonical")
        if existing[0] is not None:
            return existing[0], existing[1] == "1"

        band_keys = [f"lsh:{i}:{v}" for i, v in enumerate(bands(h))]
        members: set[str] = set()
        for m in await self._r.sunion(band_keys):
            members.add(m.decode() if isinstance(m, bytes) else m)
        members.discard(article_id)

        best: tuple[int, str] | None = None
        for cand in sorted(members):
            ch, cc = await self._r.hmget(f"sh:{cand}", "h", "cluster_id")
            if ch is None or cc is None:
                continue
            d = hamming(h, int(ch))
            if d <= self._max and (best is None or (d, cc) < best):
                best = (d, cc)

        cluster_id = best[1] if best else article_id
        canonical = best is None
        async with self._r.pipeline(transaction=True) as pipe:
            pipe.hset(
                f"sh:{article_id}",
                mapping={
                    "h": str(h),
                    "cluster_id": cluster_id,
                    "canonical": "1" if canonical else "0",
                },
            )
            pipe.expire(f"sh:{article_id}", self._window)
            for k in band_keys:
                pipe.sadd(k, article_id)
                pipe.expire(k, self._window)
            await pipe.execute()
        if not canonical:
            DEDUP_NEAR.inc()
        return cluster_id, canonical
