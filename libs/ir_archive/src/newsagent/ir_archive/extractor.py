"""Layout-aware PDF/HTML document & financial section extractor (MDQuantLab P06)."""

from __future__ import annotations

import io
import re
from typing import Any

import trafilatura
from pypdf import PdfReader
from selectolax.lexbor import LexborHTMLParser as HTMLParser

MAX_EXTRACTED_CHARS = 120_000

SECTION_PATTERNS: dict[str, tuple[str, ...]] = {
    "financial_highlights": (
        "financial highlights",
        "key figures",
        "risultati finanziari",
        "principali dati",
        "sintesi dei risultati",
        "selected financial data",
    ),
    "income_statement": (
        "income statement",
        "statements of operations",
        "consolidated statements of income",
        "conto economico",
        "revenue",
        "ricavi",
    ),
    "balance_sheet": (
        "balance sheet",
        "financial position",
        "stato patrimoniale",
        "situazione patrimoniale",
    ),
    "cash_flow": (
        "cash flows",
        "cash flow statement",
        "rendiconto finanziario",
        "free cash flow",
        "flusso di cassa",
    ),
    "guidance_outlook": (
        "outlook",
        "guidance",
        "prevedibile evoluzione",
        "prospettive",
        "forward-looking",
    ),
    "risk_factors": (
        "risk factors",
        "fattori di rischio",
        "principali rischi",
        "risk management",
    ),
}


def extract_pdf_text(content: bytes, *, max_pages: int = 45) -> str:
    """Extract text page-by-page from a PDF with [Pag. N] provenance markers."""
    reader = PdfReader(io.BytesIO(content))
    parts: list[str] = []
    total_len = 0
    for idx, page in enumerate(reader.pages[:max_pages], start=1):
        try:
            txt = (page.extract_text() or "").strip()
        except Exception:  # noqa: BLE001 — malformed PDF page shouldn't abort document
            txt = ""
        if not txt:
            continue
        block = f"[Pag. {idx}]\n{txt}"
        parts.append(block)
        total_len += len(block)
        if total_len >= MAX_EXTRACTED_CHARS:
            break
    return "\n\n".join(parts)[:MAX_EXTRACTED_CHARS]


def _extract_html_tables(html_text: str) -> list[str]:
    tree = HTMLParser(html_text)
    tables_out: list[str] = []
    for tbl in tree.css("table")[:25]:
        rows_txt: list[str] = []
        for tr in tbl.css("tr")[:40]:
            cells = [re.sub(r"\s+", " ", c.text(strip=True)) for c in tr.css("th, td")]
            cells = [c for c in cells if c]
            if len(cells) >= 2:
                rows_txt.append(" | ".join(cells[:10]))
        if len(rows_txt) >= 3:
            tables_out.append("\n".join(rows_txt))
    return tables_out


def extract_html_text(raw_bytes: bytes) -> str:
    """Extract main prose via trafilatura plus structured Markdown-like tables."""
    html_text = raw_bytes.decode("utf-8", errors="replace")
    prose = trafilatura.extract(html_text, include_tables=True) or ""
    if not prose:
        tree = HTMLParser(html_text)
        prose = tree.body.text(separator="\n", strip=True) if tree.body else ""
    tables = _extract_html_tables(html_text)
    combined = prose
    if tables:
        combined = f"{prose}\n\n[Tabelle Estratte]\n" + "\n\n".join(tables[:8])
    return combined[:MAX_EXTRACTED_CHARS]


def detect_sections(text: str) -> dict[str, str]:
    """Identify key financial sections & return concise excerpts with provenance."""
    if not text:
        return {}
    low = text.lower()
    sections: dict[str, str] = {}
    for sec_name, keywords in SECTION_PATTERNS.items():
        for kw in keywords:
            pos = low.find(kw)
            if pos != -1:
                start = max(0, pos - 120)
                end = min(len(text), pos + 1400)
                excerpt = re.sub(r"\n{3,}", "\n\n", text[start:end].strip())
                sections[sec_name] = excerpt
                break
    return sections


def extract_document(content: bytes, content_type: str) -> tuple[str, dict[str, str]]:
    """Dispatch extraction by content_type and detect financial sections."""
    if content_type == "pdf" or content[:4] == b"%PDF":
        text = extract_pdf_text(content)
    elif content_type in {"html", "xhtml"}:
        text = extract_html_text(content)
    else:
        text = content.decode("utf-8", errors="replace")[:MAX_EXTRACTED_CHARS]
    return text, detect_sections(text)


def summarize_filings_deterministic(ticker: str, filings: list[Any]) -> dict[str, Any]:
    """Build a deterministic P06 document-intelligence overview across archived filings."""
    extracted = [f for f in filings if f.status == "extracted"]
    by_source: dict[str, int] = {}
    by_type: dict[str, int] = {}
    all_sections: dict[str, dict[str, str]] = {}

    for f in filings:
        by_source[f.source_kind] = by_source.get(f.source_kind, 0) + 1
        by_type[f.doc_type] = by_type.get(f.doc_type, 0) + 1
        for sec_k, sec_v in (f.sections or {}).items():
            if sec_k not in all_sections:
                all_sections[sec_k] = {
                    "filing_title": f.title,
                    "source_kind": f.source_kind,
                    "url": f.url,
                    "excerpt": sec_v[:650],
                }

    return {
        "ticker": ticker.upper(),
        "total_filings": len(filings),
        "extracted_count": len(extracted),
        "by_source": by_source,
        "by_type": by_type,
        "sections_coverage": sorted(all_sections.keys()),
        "highlighted_sections": all_sections,
    }
