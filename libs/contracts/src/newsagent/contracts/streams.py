"""Redis stream names shared by all services."""

JOBS = "news.jobs"
RAW = "news.raw"
LINKS = "news.links"
ENRICHED = "news.enriched"
ALERTS = "news.alerts"
DLQ = "news.dlq"
TOPICS = "news.topics"
PROFILE_REQUESTS = "news.profile_requests"
REPORT_REQUESTS = "news.report_requests"
OPS = "news.ops"

# Approximate trim (XADD MAXLEN ~) per stream: bounded so Redis memory stays predictable.
DEFAULT_MAXLEN = 10_000
DLQ_MAXLEN = 100_000
MAXLEN_BY_STREAM: dict[str, int] = {
    JOBS: DEFAULT_MAXLEN,
    RAW: DEFAULT_MAXLEN,
    LINKS: DEFAULT_MAXLEN,
    ENRICHED: DEFAULT_MAXLEN,
    ALERTS: DEFAULT_MAXLEN,
    DLQ: DLQ_MAXLEN,
    TOPICS: DEFAULT_MAXLEN,
    PROFILE_REQUESTS: DEFAULT_MAXLEN,
    REPORT_REQUESTS: DEFAULT_MAXLEN,
    OPS: DEFAULT_MAXLEN,
}


def maxlen_for(stream: str) -> int:
    return MAXLEN_BY_STREAM.get(stream, DEFAULT_MAXLEN)
