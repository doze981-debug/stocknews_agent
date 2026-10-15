"""SEC EDGAR filings provider, fetched through PoliteFetcher (robots.txt is always honoured).

Params: ``{forms: ["8-K", "10-Q", "10-K"], ciks: [...], tickers: [...], max_age_h: 72}``.

Modes:
  * Watchlist (``ciks`` and/or ``tickers``): the official JSON API
    ``https://data.sec.gov/submissions/CIK##########.json``; ``filings.recent`` is filtered by
    ``forms`` and by ``acceptance/filing date >= now - max_age_h``. The canonical item URL is the
    filing index page
    ``https://www.sec.gov/Archives/edgar/data/<cik>/<accession-nodash>/<accession>-index.htm``.
    Tickers are resolved through ``https://www.sec.gov/files/company_tickers.json`` (cached 24 h in
    Redis); an unknown ticker is skipped, a watchlist that resolves to nothing yields no items.
  * All filings (no ciks/tickers): the XBRL RSS firehose
    ``https://www.sec.gov/Archives/edgar/xbrlrss.all.xml`` (override with ``params.feed_url``),
    filtered by the feed's ``edgar:formType`` and ``max_age_h``. It only lists filings with XBRL.

robots.txt: the "current filings" Atom endpoint (``/cgi-bin/browse-edgar``) is disallowed by
www.sec.gov/robots.txt (``Disallow: /cgi-bin``) and is NOT used. ``/Archives/edgar/xbrlrss.all.xml``
and ``/files/`` are not covered by any Disallow rule (robots.txt read 2026-10-15).

SEC fair access: ``SEC_USER_AGENT`` ("Company Name admin@example.com") is mandatory (empty ->
ProviderError) and sent on every request; PoliteFetcher matches robots rules with that same UA.
Requests are capped at 9 req/s overall by a shared Redis TokenBucket on top of PoliteFetcher's
per-domain bucket.
"""

import json
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from typing import ClassVar

import httpx
import structlog
from defusedxml import DefusedXmlException
from defusedxml import ElementTree as SafeET
from newsagent.common.ratelimit import TokenBucket
from newsagent.common.settings import get_settings
from newsagent.contracts.config import TopicConfig
from newsagent.plugins.polite import PoliteFetcher
from newsagent.plugins.provider import Disallowed, ProviderError, ProviderItem
from redis.asyncio import Redis

log = structlog.get_logger(__name__)

SUBMISSIONS_URL = "https://data.sec.gov/submissions/CIK{cik:010d}.json"
ARCHIVES_URL = "https://www.sec.gov/Archives/edgar/data/{cik}/{nodash}/{acc}-index.htm"
FIREHOSE_URL = "https://www.sec.gov/Archives/edgar/xbrlrss.all.xml"
TICKERS_URL = "https://www.sec.gov/files/company_tickers.json"
TICKERS_CACHE_KEY = "edgar:company_tickers"
TICKERS_TTL_S = 24 * 3600
DEFAULT_FORMS = ["8-K", "10-Q", "10-K"]
DEFAULT_MAX_AGE_H = 72
MAX_AGE_H_LIMIT = 24 * 90
MAX_FORMS = 10
MAX_WATCHLIST = 50
MAX_ITEMS = 300
RATE_PER_MIN = 540  # 9 req/s, under the SEC limit of 10
BURST = 1  # no bursts: strictly <= 9 req/s


def _now() -> datetime:
    return datetime.now(UTC)


def archives_url(cik: int, accession: str) -> str:
    return ARCHIVES_URL.format(cik=cik, nodash=accession.replace("-", ""), acc=accession)


class _UAClient:
    """Adds the SEC-declared User-Agent per request, without touching the shared client."""

    def __init__(self, http: httpx.AsyncClient, ua: str) -> None:
        self._http = http
        self._ua = ua

    async def get(self, url: str, **kw) -> httpx.Response:
        headers = {**kw.pop("headers", {}), "User-Agent": self._ua}
        return await self._http.get(url, headers=headers, **kw)


def _str_list(params: dict, key: str) -> list:
    value = params.get(key)
    if value is None:
        return []
    if not isinstance(value, list):
        raise ProviderError(f"edgar: params.{key} must be a list")
    return value


def _cik(raw) -> int:
    text = str(raw).strip()
    if isinstance(raw, bool) or not text.isdigit() or int(text) <= 0 or len(text) > 10:
        raise ProviderError(f"edgar: invalid CIK {raw!r}")
    return int(text)


def _utc(text: str | None) -> datetime | None:
    if not text:
        return None
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    return dt.astimezone(UTC) if dt.tzinfo else dt.replace(tzinfo=UTC)


def parse_submissions(data: dict, forms: set[str], cutoff: datetime) -> list[ProviderItem]:
    try:
        recent = data["filings"]["recent"]
        cik = int(data["cik"])
        accs, form_col = recent["accessionNumber"], recent["form"]
    except (KeyError, TypeError, ValueError) as e:
        raise ProviderError("edgar: submissions JSON has an unexpected format") from e
    company = str(data.get("name") or "")
    dates = recent.get("filingDate") or []
    accepted = recent.get("acceptanceDateTime") or []
    items: list[ProviderItem] = []
    for i in range(min(len(accs), len(form_col))):
        form = form_col[i]
        if form not in forms:
            continue
        published = _utc(accepted[i] if i < len(accepted) else None) or _utc(
            dates[i] if i < len(dates) else None
        )
        if published is None or published < cutoff:
            continue
        items.append(
            ProviderItem(
                url=archives_url(cik, accs[i]),
                title=f"{form} - {company}" if company else form,
                published_at=published,
                payload={"form": form, "cik": cik, "company": company},
            )
        )
    return items


def parse_firehose(content: bytes, forms: set[str], cutoff: datetime) -> list[ProviderItem]:
    try:
        root = SafeET.fromstring(content, forbid_dtd=True)
    except DefusedXmlException as e:
        raise ProviderError(f"edgar: forbidden XML construct ({type(e).__name__})") from e
    except SafeET.ParseError as e:
        raise ProviderError(f"edgar: invalid RSS XML ({e})") from e
    items: list[ProviderItem] = []
    for item in root.iter("item"):
        fields: dict[str, str] = {}
        for el in item.iter():
            fields.setdefault(el.tag.rsplit("}", 1)[-1], (el.text or "").strip())
        form = fields.get("formType")
        link = fields.get("link")
        try:
            cik = int(fields.get("cikNumber", ""))
            published = parsedate_to_datetime(fields["pubDate"]).astimezone(UTC)
        except (ValueError, KeyError, TypeError):
            continue
        if form not in forms or not link or not link.startswith("https://") or published < cutoff:
            continue
        company = fields.get("companyName", "")
        items.append(
            ProviderItem(
                url=link,
                title=f"{form} - {company}" if company else form,
                published_at=published,
                payload={"form": form, "cik": cik, "company": company},
            )
        )
    return items


class EdgarProvider:
    name: ClassVar[str] = "edgar"
    needs_redis: ClassVar[bool] = True  # robots cache, ticker cache and the shared rate limit

    def __init__(self, redis: Redis | None = None, *, now=_now) -> None:
        self._redis = redis
        self._now = now
        self._bucket: TokenBucket | None = None  # built lazily: needs a live Redis client

    async def _get(self, polite: PoliteFetcher, url: str) -> httpx.Response:
        assert self._redis is not None
        if self._bucket is None:
            self._bucket = TokenBucket(self._redis, "ratelimit:edgar", RATE_PER_MIN, BURST)
        try:
            await self._bucket.acquire()
            resp = await polite.get(url, rate_per_min=RATE_PER_MIN)
        except TimeoutError as e:
            raise ProviderError(f"edgar: rate-limit wait exceeded for {url}") from e
        except httpx.HTTPError as e:
            raise ProviderError(f"edgar: fetch failed for {url}: {e!r}") from e
        if resp.status_code != 200:
            raise ProviderError(f"edgar: {url} returned HTTP {resp.status_code}")
        return resp

    async def _ticker_map(self, polite: PoliteFetcher) -> dict[str, int]:
        assert self._redis is not None
        cached = await self._redis.get(TICKERS_CACHE_KEY)
        if cached:
            return json.loads(cached)
        resp = await self._get(polite, TICKERS_URL)
        try:
            data = resp.json()
            mapping = {
                str(v["ticker"]).upper(): int(v["cik_str"])
                for v in (data.values() if isinstance(data, dict) else [])
            }
        except (ValueError, KeyError, TypeError) as e:
            raise ProviderError("edgar: company_tickers.json has an unexpected format") from e
        if not mapping:
            raise ProviderError("edgar: company_tickers.json is empty")
        await self._redis.set(TICKERS_CACHE_KEY, json.dumps(mapping), ex=TICKERS_TTL_S)
        return mapping

    async def fetch(
        self, topic: TopicConfig, params: dict, http: httpx.AsyncClient
    ) -> list[ProviderItem]:
        ua = (get_settings().sec_user_agent or "").strip()
        if not ua:
            raise ProviderError(
                "edgar: SEC_USER_AGENT is not set (SEC requires 'Company Name admin@example.com')"
            )
        if self._redis is None:
            raise ProviderError("edgar: provider has no redis (PoliteFetcher unavailable)")
        forms = _str_list(params, "forms") or DEFAULT_FORMS
        if len(forms) > MAX_FORMS or not all(isinstance(f, str) and f.strip() for f in forms):
            raise ProviderError("edgar: params.forms must be form-type strings")
        max_age_h = params.get("max_age_h", DEFAULT_MAX_AGE_H)
        if (
            isinstance(max_age_h, bool)
            or not isinstance(max_age_h, int | float)
            or not 0 < max_age_h <= MAX_AGE_H_LIMIT
        ):
            raise ProviderError(f"edgar: max_age_h must be in (0, {MAX_AGE_H_LIMIT}]")
        ciks = {_cik(c) for c in _str_list(params, "ciks")}
        tickers = _str_list(params, "tickers")
        if not all(isinstance(t, str) and t.strip() for t in tickers):
            raise ProviderError("edgar: params.tickers must be ticker strings")
        cutoff = self._now() - timedelta(hours=max_age_h)
        wanted = {f.strip() for f in forms}
        # PoliteFetcher matches robots rules with the SEC-declared UA, and the UA is sent too.
        polite = PoliteFetcher(_UAClient(http, ua), self._redis, ua)

        if ciks or tickers:
            if tickers:
                mapping = await self._ticker_map(polite)
                for t in tickers:
                    cik = mapping.get(t.strip().upper())
                    if cik is None:
                        log.warning("edgar_unknown_ticker", ticker=t)
                    else:
                        ciks.add(cik)
            if len(ciks) > MAX_WATCHLIST:
                raise ProviderError(f"edgar: at most {MAX_WATCHLIST} companies per source")
            items: list[ProviderItem] = []
            failures: list[ProviderError] = []
            for cik in sorted(ciks):
                try:
                    resp = await self._get(polite, SUBMISSIONS_URL.format(cik=cik))
                    try:
                        data = resp.json()
                    except ValueError as e:
                        raise ProviderError("edgar: submissions endpoint returned non-JSON") from e
                    items.extend(parse_submissions(data, wanted, cutoff))
                except ProviderError as e:  # incl. Disallowed: skip just that company
                    log.warning("edgar_cik_failed", cik=cik, error=str(e))
                    failures.append(e)
            if failures and len(failures) == len(ciks):
                msg = f"edgar: all {len(ciks)} companies failed: {failures[0]}"
                if all(isinstance(f, Disallowed) for f in failures):
                    temporary = any(getattr(f, "temporary", False) for f in failures)
                    raise Disallowed(msg, temporary=temporary)
                raise ProviderError(msg)
        else:
            feed = params.get("feed_url", FIREHOSE_URL)
            if not isinstance(feed, str) or not feed.startswith("https://www.sec.gov/Archives/"):
                raise ProviderError("edgar: params.feed_url must be a www.sec.gov/Archives URL")
            items = parse_firehose((await self._get(polite, feed)).content, wanted, cutoff)

        by_url = {i.url: i for i in items}
        out = sorted(by_url.values(), key=lambda i: i.published_at, reverse=True)
        return out[:MAX_ITEMS]
