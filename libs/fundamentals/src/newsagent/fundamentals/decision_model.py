"""Zero-shot multilingual financial news Decision Model (mDeBERTa-v3 + SQLite cache).

Uses `MoritzLaurer/mDeBERTa-v3-base-mnli-xnli` to produce calibrated probabilistic
sentiment decisions (`positive` / `negative` / `neutral` + continuous score in [-1, 1])
across English, Italian, and European news, with a persistent SQLite cache and
graceful fallback when offline or when transformers/torch are absent.
"""

from __future__ import annotations

import hashlib
import os
import sqlite3
import tempfile
import threading
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import structlog

log = structlog.get_logger(__name__)

DEFAULT_DECISION_MODEL = "MoritzLaurer/mDeBERTa-v3-base-mnli-xnli"
_CANDIDATE_LABELS = [
    "positive financial impact",
    "negative financial impact",
    "neutral financial impact",
]
_HYPOTHESIS_TEMPLATE = "This market news has a {}."


def _default_cache_path() -> Path:
    env_path = os.getenv("SENTIMENT_CACHE_DB", "").strip()
    if env_path:
        return Path(env_path)
    candidate = Path("data") / "filings" / "sentiment_cache.db"
    try:
        candidate.parent.mkdir(parents=True, exist_ok=True)
        probe = candidate.parent / ".sent_probe"
        probe.write_text("ok", encoding="utf-8")
        probe.unlink(missing_ok=True)
        return candidate
    except OSError:
        return Path(tempfile.gettempdir()) / "stocknews_sentiment_cache.db"


class NewsDecisionModel:
    """Thread-safe zero-shot NLI decision classifier with persistent SQLite cache."""

    def __init__(
        self,
        *,
        model_id: str | None = None,
        cache_db: Path | str | None = None,
        enabled: bool = True,
    ) -> None:
        self.model_id = (
            model_id or os.getenv("NEWS_DECISION_MODEL", "").strip() or DEFAULT_DECISION_MODEL
        )
        self.cache_db = Path(cache_db) if cache_db else _default_cache_path()
        self.cache_db.parent.mkdir(parents=True, exist_ok=True)
        self.enabled = enabled
        self._lock = threading.Lock()
        self._pipeline: Any = None
        self._load_failed = False
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.cache_db))
        conn.row_factory = sqlite3.Row
        return conn

    def _init_db(self) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS sentiment_decisions (
                    cache_key TEXT PRIMARY KEY,
                    model_id TEXT NOT NULL,
                    label TEXT NOT NULL,
                    score REAL NOT NULL,
                    confidence REAL NOT NULL,
                    created_at TEXT NOT NULL
                )
                """
            )

    def _cache_key(self, text: str) -> str:
        raw = f"{self.model_id}||{text.strip()}"
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()

    def _get_cached(self, keys: list[str]) -> dict[str, dict[str, Any]]:
        if not keys:
            return {}
        out: dict[str, dict[str, Any]] = {}
        with self._connect() as conn:
            for i in range(0, len(keys), 200):
                chunk = keys[i : i + 200]
                placeholders = ",".join("?" for _ in chunk)
                rows = conn.execute(
                    f"SELECT cache_key, label, score, confidence FROM sentiment_decisions WHERE cache_key IN ({placeholders})",
                    chunk,
                ).fetchall()
                for r in rows:
                    out[r["cache_key"]] = {
                        "label": r["label"],
                        "score": float(r["score"]),
                        "confidence": float(r["confidence"]),
                    }
        return out

    def _put_cached(self, entries: list[tuple[str, str, float, float]]) -> None:
        if not entries:
            return
        now = datetime.now(UTC).isoformat()
        with self._connect() as conn:
            conn.executemany(
                """
                INSERT OR REPLACE INTO sentiment_decisions
                (cache_key, model_id, label, score, confidence, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                [(k, self.model_id, lbl, sc, conf, now) for k, lbl, sc, conf in entries],
            )

    def _get_pipeline(self) -> Any:
        if not self.enabled or self._load_failed:
            return None
        if self._pipeline is not None:
            return self._pipeline
        with self._lock:
            if self._pipeline is not None:
                return self._pipeline
            if self._load_failed:
                return None
            try:
                from transformers import pipeline

                self._pipeline = pipeline(
                    "zero-shot-classification",
                    model=self.model_id,
                    device=-1,
                )
                log.info("news_decision_model_loaded", model=self.model_id)
                return self._pipeline
            except Exception as exc:  # noqa: BLE001 — optional heavy ML dependency
                self._load_failed = True
                log.warning("news_decision_model_unavailable", model=self.model_id, error=str(exc))
                return None

    @staticmethod
    def _parse_nli_result(res: dict[str, Any]) -> tuple[str, float, float]:
        probs = dict(zip(res["labels"], res["scores"], strict=False))
        p_pos = float(probs.get("positive financial impact", 0.0))
        p_neg = float(probs.get("negative financial impact", 0.0))
        p_neu = float(probs.get("neutral financial impact", 0.0))
        score = round(max(-1.0, min(1.0, p_pos - p_neg)), 4)
        conf = round(max(p_pos, p_neg, p_neu), 4)
        if score >= 0.12 or (p_pos >= p_neg and p_pos >= p_neu):
            label = "positive"
        elif score <= -0.12 or (p_neg > p_pos and p_neg >= p_neu):
            label = "negative"
        else:
            label = "neutral"
        return label, score, conf

    def classify_batch(
        self,
        articles: list[dict[str, Any]],
        *,
        fallback_scorer: Callable[[str, str | None], float] | None = None,
    ) -> list[dict[str, Any]]:
        """Classify articles in place, using SQLite cache -> mDeBERTa-v3 -> fallback."""
        pending: list[tuple[int, str, str]] = []
        for idx, art in enumerate(articles):
            if art.get("sentiment_source") == "llm" and isinstance(art.get("sentiment"), (int, float)):
                continue
            title = str(art.get("title") or "").strip()
            summary = str(art.get("summary") or "").strip()
            text = f"{title}. {summary[:220]}" if summary else title
            if not text:
                continue
            pending.append((idx, self._cache_key(text), text))

        if not pending:
            return articles

        cached = self._get_cached([k for _, k, _ in pending])
        to_infer: list[tuple[int, str, str]] = []
        for idx, key, text in pending:
            hit = cached.get(key)
            if hit is not None:
                articles[idx]["sentiment"] = hit["score"]
                articles[idx]["sentiment_label"] = hit["label"]
                articles[idx]["sentiment_confidence"] = hit["confidence"]
                articles[idx]["sentiment_source"] = "mdeberta-v3"
            else:
                to_infer.append((idx, key, text))

        if not to_infer:
            return articles

        pipe = self._get_pipeline()
        if pipe is not None:
            try:
                texts = [t for _, _, t in to_infer]
                raw_results = pipe(
                    texts,
                    candidate_labels=_CANDIDATE_LABELS,
                    hypothesis_template=_HYPOTHESIS_TEMPLATE,
                    multi_label=False,
                    batch_size=16,
                )
                if isinstance(raw_results, dict):
                    raw_results = [raw_results]
                to_cache: list[tuple[str, str, float, float]] = []
                for (idx, key, _), res in zip(to_infer, raw_results, strict=False):
                    lbl, sc, conf = self._parse_nli_result(res)
                    articles[idx]["sentiment"] = sc
                    articles[idx]["sentiment_label"] = lbl
                    articles[idx]["sentiment_confidence"] = conf
                    articles[idx]["sentiment_source"] = "mdeberta-v3"
                    to_cache.append((key, lbl, sc, conf))
                self._put_cached(to_cache)
                return articles
            except Exception as exc:  # noqa: BLE001
                log.warning("news_decision_model_inference_failed", error=str(exc))

        # Fallback to deterministic lexicon scorer
        if fallback_scorer is not None:
            for idx, _, _ in to_infer:
                art = articles[idx]
                sc = fallback_scorer(str(art.get("title") or ""), art.get("summary"))
                lbl = "positive" if sc >= 0.15 else ("negative" if sc <= -0.15 else "neutral")
                art["sentiment"] = sc
                art["sentiment_label"] = lbl
                art["sentiment_confidence"] = round(min(1.0, abs(sc) + 0.35), 3)
                art["sentiment_source"] = "lexicon"

        return articles
