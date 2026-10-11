# Golden set

`articles.jsonl` holds one JSON object per line:

```json
{"id": "a1", "title": "...", "url": "...", "text": "...",
 "relevant": {"fed-rates": true}, "cluster": "c-fed"}
```

- `relevant`: topic id -> whether the article is truly relevant to that topic. Topics with no
  labels are skipped by the evaluation.
- `cluster`: articles sharing the same value are truly near-duplicates of each other.

## IMPORTANT: the current file is SYNTHETIC

The 6 rows shipped here (2 clusters of 2 articles + 2 singletons) are **invented solely to test
the harness**. They say nothing about real quality. The roughly 50 real articles required by the
spec must be collected and **annotated by the user**: no annotation can be invented. Replace
`articles.jsonl` with them (keep the format above) before trusting any number.

Note: with fewer than 10 labelled articles per topic, precision@10 degenerates to the share of
relevant articles, so the synthetic set (3 of 6) makes the keyword baseline exit with code 1.

## Running

```bash
# keyword baseline (offline)
uv run python scripts/eval_golden.py --topics config/topics.yaml --data tests/golden/articles.jsonl
# with the LLM relevance scorer (needs provider credentials such as ANTHROPIC_API_KEY)
uv run python scripts/eval_golden.py --topics config/topics.yaml --data tests/golden/articles.jsonl --llm
```

Output: `{"cluster_pairwise_precision": float, "precision_at_10": {topic: float}}`. Exit code 1 if
clustering precision < 0.90 or any precision@10 < 0.70. Clustering precision is the share of
predicted same-cluster pairs (connected components over SimHash Hamming <= 3) that are truly
same-cluster; it is defined as 1.0 when no pair is predicted.
