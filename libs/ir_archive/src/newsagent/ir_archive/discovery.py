"""Multi-source official filing discovery: SEC EDGAR + ESEF (xbrl.org) + Investor Relations pages."""

from __future__ import annotations

import asyncio
import os
import re
from typing import Any
from urllib.parse import urljoin, urlsplit

import httpx
import structlog
from newsagent.ir_archive.archive import ArchivedFiling, FilingArchive, filing_id_for_url
from newsagent.ir_archive.extractor import extract_document
from selectolax.lexbor import LexborHTMLParser as HTMLParser

log = structlog.get_logger(__name__)

SEC_SUBMISSIONS_URL = "https://data.sec.gov/submissions/CIK{cik:010d}.json"
SEC_TICKERS_URL = "https://www.sec.gov/files/company_tickers.json"
SEC_DOC_URL = "https://www.sec.gov/Archives/edgar/data/{cik}/{nodash}/{doc}"
ESEF_API_URL = "https://filings.xbrl.org/api/filings"

MAX_DOWNLOAD_BYTES = 12_000_000

_IR_SUBPATHS = (
    "/investors",
    "/investor-relations",
    "/en/investors",
    "/it/investitori",
    "/en-it/investors",
    "/it-it/investitori",
    "/en-ip/investors",
    "/it/investor-relations/bilanci-e-relazioni",
    "/en/investor-relations/reports-and-presentations/financial-reports",
    "/investors/financial-reports",
    "/investors/reports-and-presentations",
    "/bilanci-e-relazioni",
    "/financials",
    "/reports",
)

_DOC_KEYWORDS = (
    "annual-report",
    "annual_report",
    "quarterly",
    "half-year",
    "q1",
    "q2",
    "q3",
    "q4",
    "fy20",
    "10-k",
    "10-q",
    "20-f",
    "earnings",
    "results",
    "bilancio",
    "relazione",
    "trimestrale",
    "semestrale",
    "risultati",
    "financial",
    "presentation",
    "guidance",
)

_IR_NAV_KEYWORDS = (
    "investor",
    "investitor",
    "financial",
    "report",
    "bilanc",
    "relazion",
    "result",
    "risultat",
    "filing",
    "earnings",
    "presentat",
    "document",
)


def _score_ir_url(url: str) -> int:
    """Rank URLs by likelihood of containing European/US official financial reports."""
    low = url.lower()
    score = 0
    if low.endswith(".pdf"):
        score += 6
    if any(k in low for k in ("investor", "investitor")):
        score += 5
    if any(k in low for k in ("bilanc", "relazion", "annual-report", "annual_report", "financial-report", "financial-results", "financial-statement", "results", "10-k", "10-q", "20-f")):
        score += 8
    if any(k in low for k in ("quarter", "trimestr", "semestr", "half-year", "earnings", "presentat")):
        score += 4
    if any(y in low for y in ("2026", "2025", "2024")):
        score += 3
    if any(bad in low for bad in ("editorial", "career", "privacy", "cookie", "sustainability", "esg", "foundation", "newsroom/201")):
        score -= 6
    return score


def parse_sitemap_ir_urls(xml_text: str, *, limit: int = 12) -> tuple[list[str], list[str]]:
    """Extract (child_sitemap_urls, ranked_ir_page_or_pdf_urls) from sitemap XML."""
    locs = re.findall(r"<loc>\s*([^<\s]+)\s*</loc>", xml_text)
    if "<sitemapindex" in xml_text[:600].lower():
        child_maps = sorted(
            locs,
            key=lambda u: (
                0 if any(k in u.lower() for k in ("invest", "doc", "report", "en-", "it-", "/en/", "/it/")) else 1,
                u,
            ),
        )
        return child_maps[:4], []

    scored: list[tuple[int, str]] = []
    for u in locs:
        sc = _score_ir_url(u)
        if sc >= 5:
            scored.append((sc, u))
    scored.sort(key=lambda x: x[0], reverse=True)
    return [], [u for _, u in scored[:limit]]


def _classify_doc_type(text: str) -> str:
    low = text.lower()
    if "10-k" in low or "annual" in low or "relazione finanziaria annuale" in low or "bilancio" in low:
        return "annual_report"
    if "10-q" in low or "quarter" in low or "trimestr" in low or re.search(r"\bq[1-4]\b", low):
        return "quarterly_report"
    if "half-year" in low or "semestr" in low or "h1" in low:
        return "half_year_report"
    if "presentation" in low or "slides" in low or "presentazione" in low:
        return "presentation"
    if "8-k" in low or "press" in low or "comunicato" in low:
        return "press_release"
    return "ir_document"


def extract_ir_links_from_html(base_url: str, html_text: str) -> tuple[list[dict[str, str]], list[str]]:
    """Return (candidate_document_links, candidate_ir_subpage_links) from an HTML page."""
    tree = HTMLParser(html_text)
    base_host = urlsplit(base_url).netloc.lower()
    docs: list[dict[str, str]] = []
    subpages: list[str] = []
    seen_urls: set[str] = set()

    for node in tree.css("a[href]"):
        href = (node.attributes.get("href") or "").strip()
        if not href or href.startswith(("#", "mailto:", "javascript:", "tel:")):
            continue
        abs_url = urljoin(base_url, href)
        parsed = urlsplit(abs_url)
        if parsed.scheme not in {"http", "https"} or abs_url in seen_urls:
            continue
        seen_urls.add(abs_url)

        label = re.sub(r"\s+", " ", node.text(strip=True))
        combined = f"{label} {parsed.path}".lower()

        is_pdf = parsed.path.lower().endswith(".pdf")
        if is_pdf and any(k in combined for k in _DOC_KEYWORDS):
            docs.append({"url": abs_url, "title": label or parsed.path.rsplit("/", 1)[-1], "kind": "pdf"})
        elif any(k in combined for k in ("10-k", "10-q", "annual-report", "relazione-finanziaria", "bilancio")):
            docs.append({"url": abs_url, "title": label or abs_url, "kind": "html"})
        elif parsed.netloc.lower() == base_host and any(k in combined for k in _IR_NAV_KEYWORDS):
            subpages.append(abs_url)

    return docs, subpages


async def resolve_company_website(
    ticker: str,
    company_name: str | None,
    *,
    client: httpx.AsyncClient,
) -> str | None:
    """Resolve official corporate/IR website via Yahoo quoteSummary or clean domain heuristic."""
    try:
        resp = await client.get(
            f"https://query1.finance.yahoo.com/v10/finance/quoteSummary/{ticker}",
            params={"modules": "assetProfile,summaryProfile"},
        )
        if resp.status_code == 200:
            res = ((resp.json().get("quoteSummary") or {}).get("result") or [{}])[0]
            for mod in ("assetProfile", "summaryProfile"):
                site = (res.get(mod) or {}).get("website")
                if isinstance(site, str) and site.startswith(("http://", "https://")):
                    return site.rstrip("/")
    except (httpx.HTTPError, ValueError):
        pass

    # Fallback heuristic from company name (e.g., "Eni S.p.A." -> https://www.eni.com)
    if company_name:
        clean = re.sub(r"\b(inc|corp|corporation|spa|s\.p\.a\.|se|ag|sa|nv|plc|ltd|limited|group|holdings)\b", "", company_name, flags=re.IGNORECASE)
        token = re.sub(r"[^a-z0-9]", "", clean.lower().split()[0] if clean.split() else "")
        if len(token) >= 3:
            for candidate in (f"https://investor.{token}.com", f"https://www.{token}.com"):
                try:
                    r = await client.head(candidate, follow_redirects=True, timeout=4.0)
                    if r.status_code < 400:
                        return str(r.url).rstrip("/")
                except httpx.HTTPError:
                    continue
    return None


class FilingDiscoveryService:
    """Discovers, downloads, extracts, and archives official financial filings."""

    def __init__(
        self,
        archive: FilingArchive | None = None,
        *,
        sec_user_agent: str = "",
        timeout_s: float = 15.0,
    ) -> None:
        self.archive = archive or FilingArchive()
        self.sec_user_agent = (
            sec_user_agent
            or os.getenv("SEC_USER_AGENT", "").strip()
            or "MDQuantLab Research research@mdquantlab.local"
        )
        self.timeout_s = timeout_s

    async def discover_and_archive(
        self,
        ticker: str,
        *,
        company_name: str | None = None,
        ir_url: str | None = None,
        max_downloads: int = 5,
    ) -> dict[str, Any]:
        symbol = ticker.strip().upper()
        discovered: list[ArchivedFiling] = []
        notes: list[str] = []

        async with httpx.AsyncClient(
            timeout=self.timeout_s,
            follow_redirects=True,
            headers={"User-Agent": "Mozilla/5.0 (compatible; StockNewsAgent/1.0)"},
        ) as client:
            # 1. Try SEC EDGAR official submissions (US / ADR)
            sec_items = await self._discover_sec_edgar(symbol, company_name, client)
            if sec_items:
                discovered.extend(sec_items)
                notes.append(f"SEC EDGAR: trovati {len(sec_items)} filing ufficiali (10-K/10-Q/20-F).")

            # 2. Try European ESEF filings.xbrl.org (if non-US or company_name available)
            if not sec_items or "." in symbol:
                esef_items = await self._discover_esef(symbol, company_name, client)
                if esef_items:
                    discovered.extend(esef_items)
                    notes.append(f"ESEF (filings.xbrl.org): trovati {len(esef_items)} filing europei.")

            # 3. Discover Investor Relations page (explicit ir_url or auto-resolved corporate website)
            target_ir = ir_url.strip() if ir_url and ir_url.strip() else None
            if not target_ir:
                target_ir = await resolve_company_website(symbol, company_name, client=client)
            if target_ir:
                ir_items = await self._discover_ir_pages(symbol, company_name, target_ir, client)
                if ir_items:
                    discovered.extend(ir_items)
                    notes.append(f"Investor Relations ({target_ir}): trovati {len(ir_items)} documenti.")
                else:
                    notes.append(f"Investor Relations ({target_ir}): nessun PDF/bilancio diretto rilevato.")
            elif not sec_items:
                notes.append("Sito Investor Relations non rilevato automaticamente (puoi incollare l'URL IR manualmente).")

            # Deduplicate by filing_id and download/extract top N
            unique: dict[str, ArchivedFiling] = {}
            for f in discovered:
                if f.filing_id not in unique:
                    unique[f.filing_id] = f
            candidates = list(unique.values())[: max(max_downloads * 2, 10)]

            downloaded_count = 0
            for f in candidates:
                self.archive.upsert_filing(f)
                if downloaded_count < max_downloads:
                    ok = await self._download_and_extract(f, client)
                    if ok:
                        downloaded_count += 1

        all_filings = self.archive.list_filings(symbol, include_text=False)
        return {
            "ticker": symbol,
            "discovered_now": len(unique),
            "extracted_now": downloaded_count,
            "total_archived": len(all_filings),
            "notes": notes,
            "filings": [f.model_dump(mode="json", exclude={"extracted_text"}) for f in all_filings],
        }

    async def _discover_sec_edgar(
        self, symbol: str, company_name: str | None, client: httpx.AsyncClient
    ) -> list[ArchivedFiling]:
        if "." in symbol and not symbol.endswith((".A", ".B")):
            return []
        headers = {"User-Agent": self.sec_user_agent, "Accept": "application/json"}
        try:
            t_resp = await client.get(SEC_TICKERS_URL, headers=headers)
            if t_resp.status_code != 200:
                return []
            mapping = t_resp.json()
            cik_num: int | None = None
            clean_sym = symbol.replace(".", "-")
            for rec in mapping.values():
                if str(rec.get("ticker", "")).upper().replace(".", "-") == clean_sym:
                    cik_num = int(rec["cik_str"])
                    break
            if cik_num is None:
                return []

            s_resp = await client.get(SEC_SUBMISSIONS_URL.format(cik=cik_num), headers=headers)
            if s_resp.status_code != 200:
                return []
            sub = s_resp.json()
            recent = (sub.get("filings") or {}).get("recent") or {}
            forms = recent.get("form") or []
            accs = recent.get("accessionNumber") or []
            dates = recent.get("filingDate") or []
            r_dates = recent.get("reportDate") or []
            p_docs = recent.get("primaryDocument") or []
            comp = sub.get("name") or company_name

            out: list[ArchivedFiling] = []
            for form, acc, f_date, r_date, doc in zip(forms, accs, dates, r_dates, p_docs):
                if form not in {"10-K", "10-K/A", "10-Q", "10-Q/A", "20-F", "20-F/A"}:
                    continue
                nodash = acc.replace("-", "")
                url = SEC_DOC_URL.format(cik=cik_num, nodash=nodash, doc=doc)
                out.append(
                    ArchivedFiling(
                        filing_id=filing_id_for_url(url),
                        ticker=symbol,
                        company_name=comp,
                        source_kind="sec_edgar",
                        doc_type=form,
                        title=f"{comp or symbol} {form} ({r_date or f_date})",
                        url=url,
                        period_end=r_date or None,
                        filed_at=f_date or None,
                        content_type="html",
                        status="discovered",
                    )
                )
                if len(out) >= 6:
                    break
            return out
        except (httpx.HTTPError, ValueError, KeyError) as exc:
            log.warning("sec_edgar_discovery_failed", ticker=symbol, error=str(exc))
            return []

    async def _discover_esef(
        self, symbol: str, company_name: str | None, client: httpx.AsyncClient
    ) -> list[ArchivedFiling]:
        query_name = (company_name or symbol.split(".")[0]).split(",")[0].split(".")[0].strip()
        if len(query_name) < 3:
            return []
        try:
            resp = await client.get(
                ESEF_API_URL,
                params={"filter[entity.name]": query_name, "page[size]": "5"},
                timeout=6.0,
            )
            if resp.status_code != 200:
                return []
            data = resp.json().get("data") or []
            out: list[ArchivedFiling] = []
            for row in data:
                attrs = row.get("attributes") or {}
                rep_url = attrs.get("report_url") or attrs.get("package_url")
                if not rep_url:
                    continue
                if rep_url.startswith("/"):
                    rep_url = f"https://filings.xbrl.org{rep_url}"
                p_end = attrs.get("period_end")
                out.append(
                    ArchivedFiling(
                        filing_id=filing_id_for_url(rep_url),
                        ticker=symbol,
                        company_name=company_name,
                        source_kind="esef_xbrl",
                        doc_type="esef_report",
                        title=f"{company_name or symbol} ESEF Filing ({p_end or 'n/d'})",
                        url=rep_url,
                        period_end=p_end,
                        filed_at=attrs.get("date_added"),
                        content_type="xhtml" if rep_url.endswith((".html", ".xhtml", ".htm")) else "html",
                        status="discovered",
                    )
                )
            return out
        except (httpx.HTTPError, ValueError):
            return []

    async def _discover_sitemap_ir_urls(
        self, root_origin: str, client: httpx.AsyncClient
    ) -> list[str]:
        sitemaps: list[str] = []
        try:
            r_resp = await client.get(f"{root_origin}/robots.txt", timeout=5.0)
            if r_resp.status_code == 200:
                for line in r_resp.text.splitlines():
                    if line.lower().startswith("sitemap:"):
                        sm = line.split(":", 1)[1].strip()
                        if sm.startswith("http"):
                            sitemaps.append(sm)
        except httpx.HTTPError:
            pass
        if not sitemaps:
            sitemaps = [f"{root_origin}/sitemap.xml", f"{root_origin}/sitemap_index.xml"]

        # Prefer English/Italian sitemaps first, cap at 3
        sitemaps.sort(
            key=lambda u: (0 if any(t in u.lower() for t in ("/en", "/it", "doc", "invest")) else 1, u)
        )
        found_urls: list[str] = []
        queue = sitemaps[:3]
        seen_sm: set[str] = set()
        while queue and len(seen_sm) < 5:
            sm_url = queue.pop(0)
            if sm_url in seen_sm:
                continue
            seen_sm.add(sm_url)
            try:
                resp = await client.get(sm_url, timeout=7.0)
                if resp.status_code != 200 or "<loc>" not in resp.text:
                    continue
                child_maps, ir_urls = parse_sitemap_ir_urls(resp.text, limit=10)
                for cm in child_maps:
                    if cm not in seen_sm:
                        queue.append(cm)
                found_urls.extend(ir_urls)
                if len(found_urls) >= 12:
                    break
            except httpx.HTTPError:
                continue
        return list(dict.fromkeys(found_urls))[:12]

    async def _discover_ir_pages(
        self, symbol: str, company_name: str | None, base_url: str, client: httpx.AsyncClient
    ) -> list[ArchivedFiling]:
        parsed = urlsplit(base_url)
        root_origin = f"{parsed.scheme}://{parsed.netloc}"
        sitemap_urls = await self._discover_sitemap_ir_urls(root_origin, client)

        # Seed priority queue with direct PDFs from sitemap + high-score IR pages
        docs: list[dict[str, str]] = []
        candidate_pages: list[str] = []
        for u in sitemap_urls:
            if u.lower().endswith(".pdf"):
                docs.append({"url": u, "title": u.rsplit("/", 1)[-1], "kind": "pdf"})
            else:
                candidate_pages.append(u)

        candidate_pages.extend([base_url] + [f"{root_origin}{p}" for p in _IR_SUBPATHS])
        seen_pages: set[str] = set()

        # Scored BFS (crawl highest-value financial/IR pages first, up to 8 pages)
        checked = 0
        while candidate_pages and checked < 8:
            candidate_pages.sort(key=_score_ir_url, reverse=True)
            page_url = candidate_pages.pop(0)
            if page_url in seen_pages:
                continue
            seen_pages.add(page_url)
            try:
                resp = await client.get(page_url, timeout=7.0)
                if resp.status_code != 200 or "html" not in (resp.headers.get("content-type") or "").lower():
                    continue
                checked += 1
                found_docs, subpages = extract_ir_links_from_html(str(resp.url), resp.text)
                docs.extend(found_docs)
                for sp in subpages:
                    if sp not in seen_pages and _score_ir_url(sp) >= 4:
                        candidate_pages.append(sp)
                if len(docs) >= 14:
                    break
            except httpx.HTTPError:
                continue

        out: list[ArchivedFiling] = []
        seen_doc_urls: set[str] = set()
        for d in docs:
            u = d["url"]
            if u in seen_doc_urls:
                continue
            seen_doc_urls.add(u)
            title = d["title"][:180]
            out.append(
                ArchivedFiling(
                    filing_id=filing_id_for_url(u),
                    ticker=symbol,
                    company_name=company_name,
                    source_kind="investor_relations",
                    doc_type=_classify_doc_type(f"{title} {u}"),
                    title=title,
                    url=u,
                    content_type=d["kind"],
                    status="discovered",
                )
            )
            if len(out) >= 10:
                break
        return out

    async def _download_and_extract(self, filing: ArchivedFiling, client: httpx.AsyncClient) -> bool:
        headers = (
            {"User-Agent": self.sec_user_agent}
            if filing.source_kind == "sec_edgar"
            else {"User-Agent": "Mozilla/5.0 (compatible; StockNewsAgent/1.0)"}
        )
        try:
            resp = await client.get(filing.url, headers=headers, timeout=15.0)
            if resp.status_code != 200:
                filing.status = "error"
                filing.error = f"HTTP {resp.status_code}"
                self.archive.upsert_filing(filing)
                return False
            content = resp.content
            if len(content) > MAX_DOWNLOAD_BYTES:
                content = content[:MAX_DOWNLOAD_BYTES]
            ctype = filing.content_type
            hdr_ct = (resp.headers.get("content-type") or "").lower()
            if "pdf" in hdr_ct or content[:4] == b"%PDF":
                ctype = "pdf"
            elif "html" in hdr_ct:
                ctype = "html"

            ext = "pdf" if ctype == "pdf" else "html"
            local_path, digest = self.archive.save_raw_bytes(
                filing.ticker, f"{filing.filing_id}.{ext}", content
            )
            text, sections = await asyncio.to_thread(extract_document, content, ctype)
            filing.content_type = ctype
            filing.local_path = local_path
            filing.sha256 = digest
            filing.extracted_text = text
            filing.sections = sections
            filing.status = "extracted" if text else "archived"
            filing.error = None
            self.archive.upsert_filing(filing)
            return True
        except (httpx.HTTPError, OSError, ValueError) as exc:
            filing.status = "error"
            filing.error = str(exc)
            self.archive.upsert_filing(filing)
            return False
