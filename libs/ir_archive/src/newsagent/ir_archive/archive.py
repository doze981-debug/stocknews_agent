"""Persistent SQLite + filesystem archive for official filings & IR documents (P01 + P06)."""

from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import tempfile
from datetime import UTC, datetime
from pathlib import Path

from pydantic import BaseModel, Field


class ArchivedFiling(BaseModel):
    filing_id: str
    ticker: str
    company_name: str | None = None
    source_kind: str  # sec_edgar | esef_xbrl | investor_relations
    doc_type: str  # 10-K | 10-Q | 8-K | annual_report | quarterly_report | press_release | etc.
    title: str
    url: str
    period_end: str | None = None
    filed_at: str | None = None
    fetched_at: str = Field(default_factory=lambda: datetime.now(UTC).isoformat())
    content_type: str = "html"  # pdf | html | xhtml | text
    sha256: str = ""
    local_path: str | None = None
    extracted_text: str = ""
    sections: dict[str, str] = Field(default_factory=dict)
    status: str = "discovered"  # discovered | archived | extracted | error
    error: str | None = None


def default_archive_dir() -> Path:
    env_dir = os.getenv("IR_ARCHIVE_DIR", "").strip()
    if env_dir:
        return Path(env_dir)
    candidate = Path("data") / "filings"
    try:
        candidate.mkdir(parents=True, exist_ok=True)
        probe = candidate / ".write_test"
        probe.write_text("ok", encoding="utf-8")
        probe.unlink(missing_ok=True)
        return candidate
    except OSError:
        fallback = Path(tempfile.gettempdir()) / "stocknews_filings"
        fallback.mkdir(parents=True, exist_ok=True)
        return fallback


def filing_id_for_url(url: str) -> str:
    return hashlib.sha256(url.strip().encode("utf-8")).hexdigest()[:24]


class FilingArchive:
    """SQLite-backed local repository of official financial filings with passage retrieval."""

    def __init__(self, base_dir: Path | str | None = None) -> None:
        self.base_dir = Path(base_dir) if base_dir else default_archive_dir()
        self.base_dir.mkdir(parents=True, exist_ok=True)
        self.db_path = self.base_dir / "archive.db"
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path))
        conn.row_factory = sqlite3.Row
        return conn

    def _init_db(self) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS filings (
                    filing_id TEXT PRIMARY KEY,
                    ticker TEXT NOT NULL,
                    company_name TEXT,
                    source_kind TEXT NOT NULL,
                    doc_type TEXT NOT NULL,
                    title TEXT NOT NULL,
                    url TEXT NOT NULL,
                    period_end TEXT,
                    filed_at TEXT,
                    fetched_at TEXT NOT NULL,
                    content_type TEXT NOT NULL,
                    sha256 TEXT NOT NULL,
                    local_path TEXT,
                    extracted_text TEXT NOT NULL DEFAULT '',
                    sections_json TEXT NOT NULL DEFAULT '{}',
                    status TEXT NOT NULL,
                    error TEXT
                )
                """
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_filings_ticker ON filings(ticker, filed_at DESC)"
            )

    def save_raw_bytes(self, ticker: str, filename: str, content: bytes) -> tuple[str, str]:
        safe_name = re.sub(r"[^A-Za-z0-9._-]+", "_", filename)[:100] or "document.bin"
        t_dir = self.base_dir / ticker.upper()
        t_dir.mkdir(parents=True, exist_ok=True)
        dest = t_dir / safe_name
        dest.write_bytes(content)
        digest = hashlib.sha256(content).hexdigest()
        return str(dest), digest

    def upsert_filing(self, filing: ArchivedFiling) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO filings (
                    filing_id, ticker, company_name, source_kind, doc_type, title, url,
                    period_end, filed_at, fetched_at, content_type, sha256, local_path,
                    extracted_text, sections_json, status, error
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(filing_id) DO UPDATE SET
                    company_name=COALESCE(excluded.company_name, filings.company_name),
                    title=excluded.title,
                    period_end=COALESCE(excluded.period_end, filings.period_end),
                    filed_at=COALESCE(excluded.filed_at, filings.filed_at),
                    fetched_at=excluded.fetched_at,
                    content_type=excluded.content_type,
                    sha256=CASE WHEN excluded.sha256 != '' THEN excluded.sha256 ELSE filings.sha256 END,
                    local_path=COALESCE(excluded.local_path, filings.local_path),
                    extracted_text=CASE WHEN excluded.extracted_text != '' THEN excluded.extracted_text ELSE filings.extracted_text END,
                    sections_json=CASE WHEN excluded.sections_json != '{}' THEN excluded.sections_json ELSE filings.sections_json END,
                    status=excluded.status,
                    error=excluded.error
                """,
                (
                    filing.filing_id,
                    filing.ticker.upper(),
                    filing.company_name,
                    filing.source_kind,
                    filing.doc_type,
                    filing.title,
                    filing.url,
                    filing.period_end,
                    filing.filed_at,
                    filing.fetched_at,
                    filing.content_type,
                    filing.sha256,
                    filing.local_path,
                    filing.extracted_text,
                    json.dumps(filing.sections, ensure_ascii=False),
                    filing.status,
                    filing.error,
                ),
            )

    def _row_to_model(self, row: sqlite3.Row, *, include_text: bool = True) -> ArchivedFiling:
        return ArchivedFiling(
            filing_id=row["filing_id"],
            ticker=row["ticker"],
            company_name=row["company_name"],
            source_kind=row["source_kind"],
            doc_type=row["doc_type"],
            title=row["title"],
            url=row["url"],
            period_end=row["period_end"],
            filed_at=row["filed_at"],
            fetched_at=row["fetched_at"],
            content_type=row["content_type"],
            sha256=row["sha256"],
            local_path=row["local_path"],
            extracted_text=row["extracted_text"] if include_text else "",
            sections=json.loads(row["sections_json"] or "{}"),
            status=row["status"],
            error=row["error"],
        )

    def list_filings(self, ticker: str, *, include_text: bool = False) -> list[ArchivedFiling]:
        sym = ticker.strip().upper()
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT * FROM filings
                WHERE ticker = ?
                ORDER BY COALESCE(filed_at, period_end, fetched_at) DESC
                """,
                (sym,),
            ).fetchall()
        return [self._row_to_model(r, include_text=include_text) for r in rows]

    def search_passages(
        self, ticker: str, query: str, *, limit: int = 5
    ) -> list[dict[str, str]]:
        """Retrieve relevant passages from archived official filings with citations."""
        filings = self.list_filings(ticker, include_text=True)
        terms = [t for t in re.findall(r"[a-z0-9]{3,}", query.lower())]
        scored: list[tuple[int, dict[str, str]]] = []
        for f in filings:
            if not f.extracted_text:
                continue
            chunks = [
                c.strip()
                for c in re.split(r"\n{2,}", f.extracted_text)
                if len(c.strip()) >= 40
            ]
            for idx, chunk in enumerate(chunks[:120]):
                low = chunk.lower()
                score = sum(low.count(t) for t in terms) if terms else 1
                if score <= 0 and terms:
                    continue
                scored.append(
                    (
                        score,
                        {
                            "filing_id": f.filing_id,
                            "title": f.title,
                            "doc_type": f.doc_type,
                            "source_kind": f.source_kind,
                            "url": f.url,
                            "chunk_index": str(idx),
                            "excerpt": chunk[:900],
                        },
                    )
                )
        scored.sort(key=lambda x: x[0], reverse=True)
        return [item for _, item in scored[:limit]]
