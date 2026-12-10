"""Official filing discovery, PDF/HTML extraction, and persistent archive (P06 + P01)."""

from newsagent.ir_archive.archive import ArchivedFiling, FilingArchive, filing_id_for_url
from newsagent.ir_archive.discovery import (
    FilingDiscoveryService,
    extract_ir_links_from_html,
    parse_sitemap_ir_urls,
    resolve_company_website,
)
from newsagent.ir_archive.extractor import (
    detect_sections,
    extract_document,
    extract_html_text,
    extract_pdf_text,
    summarize_filings_deterministic,
)

__all__ = [
    "ArchivedFiling",
    "FilingArchive",
    "FilingDiscoveryService",
    "detect_sections",
    "extract_document",
    "extract_html_text",
    "extract_ir_links_from_html",
    "extract_pdf_text",
    "filing_id_for_url",
    "parse_sitemap_ir_urls",
    "resolve_company_website",
    "summarize_filings_deterministic",
]
