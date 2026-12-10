from pathlib import Path

from newsagent.ir_archive import (
    ArchivedFiling,
    FilingArchive,
    detect_sections,
    extract_document,
    extract_ir_links_from_html,
    filing_id_for_url,
    parse_sitemap_ir_urls,
    summarize_filings_deterministic,
)


def test_archive_upsert_and_passage_search(tmp_path: Path):
    archive = FilingArchive(base_dir=tmp_path)
    text = (
        "Financial Highlights\nRevenue rose 22% to $10.5B in FY2025.\n\n"
        "Guidance and Outlook\nManagement expects strong data center demand in 2026.\n\n"
        "Risk Factors\nExport restrictions and tariffs remain a material risk."
    )
    sections = detect_sections(text)
    assert "financial_highlights" in sections
    assert "guidance_outlook" in sections
    assert "risk_factors" in sections

    f = ArchivedFiling(
        filing_id=filing_id_for_url("https://example.com/ir/annual-2025.pdf"),
        ticker="NVDA",
        company_name="NVIDIA Corp",
        source_kind="investor_relations",
        doc_type="annual_report",
        title="Annual Report 2025",
        url="https://example.com/ir/annual-2025.pdf",
        extracted_text=text,
        sections=sections,
        status="extracted",
    )
    archive.upsert_filing(f)
    listed = archive.list_filings("NVDA")
    assert len(listed) == 1
    assert listed[0].title == "Annual Report 2025"

    passages = archive.search_passages("NVDA", "guidance data center", limit=2)
    assert len(passages) >= 1
    assert "data center" in passages[0]["excerpt"].lower()

    summary = summarize_filings_deterministic("NVDA", listed)
    assert summary["extracted_count"] == 1
    assert "guidance_outlook" in summary["sections_coverage"]


def test_extract_ir_links_and_html_tables():
    html = """
    <html><body>
      <nav>
        <a href="/investors/financial-reports">Financial Reports</a>
        <a href="/contact">Contact Us</a>
      </nav>
      <main>
        <a href="/docs/eni-annual-report-2025.pdf">Annual Report 2025 PDF</a>
        <a href="/docs/privacy-policy.pdf">Privacy Policy</a>
        <table>
          <tr><th>Metric</th><th>2025</th><th>2024</th></tr>
          <tr><td>Revenue</td><td>88B</td><td>80B</td></tr>
          <tr><td>Net Income</td><td>5B</td><td>4B</td></tr>
        </table>
      </main>
    </body></html>
    """
    docs, subpages = extract_ir_links_from_html("https://www.eni.com/en/investors.html", html)
    assert any("eni-annual-report-2025.pdf" in d["url"] for d in docs)
    assert not any("privacy-policy.pdf" in d["url"] for d in docs)
    assert any("financial-reports" in u for u in subpages)

    extracted, secs = extract_document(html.encode("utf-8"), "html")
    assert "Revenue | 88B | 80B" in extracted
    assert "income_statement" in secs


def test_parse_sitemap_ir_urls():
    sitemap_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
      <url><loc>https://www.eni.com/en-IT/about/sustainability.html</loc></url>
      <url><loc>https://www.eni.com/en-IT/investors/financial-results-2025.html</loc></url>
      <url><loc>https://www.eni.com/assets/documents/annual-report-2025.pdf</loc></url>
    </urlset>"""
    children, urls = parse_sitemap_ir_urls(sitemap_xml)
    assert children == []
    assert "https://www.eni.com/assets/documents/annual-report-2025.pdf" in urls
    assert "https://www.eni.com/en-IT/investors/financial-results-2025.html" in urls
    assert not any("sustainability" in u for u in urls)
