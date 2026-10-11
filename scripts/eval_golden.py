"""Offline evaluation of near-duplicate clustering and topic relevance on a golden set.

Usage:
    uv run python scripts/eval_golden.py --topics config/topics.yaml \
        --data tests/golden/articles.jsonl [--llm]

Prints ``{"cluster_pairwise_precision": float, "precision_at_10": {topic: float}}`` and exits 1
when clustering precision < 0.90 or any precision@10 < 0.70 (spec section 1.3 thresholds).
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from collections.abc import Collection, Iterable, Mapping
from itertools import combinations
from pathlib import Path

from newsagent.common.simhash import hamming, simhash64
from newsagent.contracts.config import TopicsConfig, load_topics

MAX_HAMMING = 3  # mirrors ClusterIndex's max_distance default (a constructor arg, not importable)
MIN_CLUSTER_PRECISION = 0.90
MIN_PRECISION_AT_10 = 0.70
K = 10
DEFAULT_MODEL = "anthropic/claude-haiku-4-5"


def load_rows(path: Path) -> list[dict]:
    rows = []
    for line in Path(path).read_text(encoding="utf-8").splitlines():
        if line.strip():
            rows.append(json.loads(line))
    return rows


def cluster_hashes(hashes: Mapping[str, int], threshold: int = MAX_HAMMING) -> list[set[str]]:
    """Connected components of the graph linking ids whose hashes differ by <= threshold bits."""
    parent = {i: i for i in hashes}

    def find(x: str) -> str:
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    for a, b in combinations(hashes, 2):
        if hamming(hashes[a], hashes[b]) <= threshold:
            parent[find(a)] = find(b)
    groups: dict[str, set[str]] = {}
    for i in hashes:
        groups.setdefault(find(i), set()).add(i)
    return list(groups.values())


def _pairs(clusters: Iterable[Collection[str]]) -> set[frozenset[str]]:
    return {frozenset(p) for c in clusters for p in combinations(sorted(c), 2)}


def pairwise_precision(
    pred_clusters: Iterable[Collection[str]], true_clusters: Iterable[Collection[str]]
) -> float:
    """(# predicted-same pairs that are truly same) / (# predicted-same pairs).

    Defined as 1.0 when no pair is predicted (nothing was wrongly merged).
    """
    pred = _pairs(pred_clusters)
    if not pred:
        return 1.0
    return len(pred & _pairs(true_clusters)) / len(pred)


def precision_at_k(scores: Mapping[str, float], labels: Mapping[str, bool], k: int) -> float | None:
    """Rank ids by score (desc, ties by id), take top min(k, n); precision = relevant / taken.

    Returns None when there is nothing to rank. Note: with fewer than k articles this equals
    the base rate of relevant articles.
    """
    ranked = sorted(scores, key=lambda i: (-scores[i], i))[: min(k, len(scores))]
    if not ranked:
        return None
    return sum(1 for i in ranked if labels.get(i)) / len(ranked)


class _NoBudget:
    """Budget stub for offline evaluation: always allows, records nothing."""

    async def allows(self, priority: str) -> bool:
        return True

    async def add(self, usd: float) -> None:
        return None

    async def spent(self) -> float:
        return 0.0


async def _llm_scores(
    rows: list[dict], config: TopicsConfig, model: str
) -> dict[str, dict[str, float]]:
    from newsagent.enricher.llm import LlmEnricher

    root = Path(__file__).resolve().parents[1]
    enricher = LlmEnricher(
        model,
        None,
        root / "config" / "prompts" / "enrich_v1.md",
        _NoBudget(),
    )
    out: dict[str, dict[str, float]] = {}
    for r in rows:
        res = await enricher.enrich(r["title"], r["text"][:4000], config.topics)
        out[r["id"]] = dict(res.relevance) if res else {}
    return out


def evaluate(
    rows: list[dict], config: TopicsConfig, use_llm: bool = False, model: str = DEFAULT_MODEL
) -> dict:
    hashes = {r["id"]: h for r in rows if (h := simhash64(r["title"])) is not None}
    pred = cluster_hashes(hashes)
    pred += [{r["id"]} for r in rows if r["id"] not in hashes]
    true: dict[str, set[str]] = {}
    for r in rows:
        true.setdefault(r["cluster"], set()).add(r["id"])

    if use_llm:
        per_article = asyncio.run(_llm_scores(rows, config, model))
    else:
        from newsagent.enricher.prefilter import keyword_scores

        per_article = {
            r["id"]: {
                k: float(v)
                for k, v in keyword_scores(f"{r['title']} {r['text']}", config.topics).items()
            }
            for r in rows
        }

    topic_ids = sorted({t for r in rows for t in r.get("relevant", {})})
    p10: dict[str, float] = {}
    for topic in topic_ids:
        labelled = [r for r in rows if topic in r.get("relevant", {})]
        scores = {r["id"]: per_article[r["id"]].get(topic, 0.0) for r in labelled}
        labels = {r["id"]: bool(r["relevant"][topic]) for r in labelled}
        p = precision_at_k(scores, labels, K)
        if p is not None:
            p10[topic] = p
    return {
        "cluster_pairwise_precision": pairwise_precision(pred, true.values()),
        "precision_at_10": p10,
    }


def passes(result: dict) -> bool:
    return result["cluster_pairwise_precision"] >= MIN_CLUSTER_PRECISION and all(
        v >= MIN_PRECISION_AT_10 for v in result["precision_at_10"].values()
    )


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--topics", type=Path, required=True)
    p.add_argument("--data", type=Path, required=True)
    p.add_argument("--llm", action="store_true", help="use LlmEnricher instead of keyword baseline")
    p.add_argument("--model", default=DEFAULT_MODEL, help="LLM model for --llm")
    args = p.parse_args(argv)
    result = evaluate(
        load_rows(args.data), load_topics(args.topics), use_llm=args.llm, model=args.model
    )
    print(json.dumps(result, indent=2))
    return 0 if passes(result) else 1


if __name__ == "__main__":
    sys.exit(main())
