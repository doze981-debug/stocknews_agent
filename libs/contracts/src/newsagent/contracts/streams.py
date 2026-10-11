"""Redis stream names shared by all services."""

JOBS = "news.jobs"
RAW = "news.raw"
LINKS = "news.links"
ENRICHED = "news.enriched"
ALERTS = "news.alerts"
DLQ = "news.dlq"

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
}


def maxlen_for(stream: str) -> int:
    return MAXLEN_BY_STREAM.get(stream, DEFAULT_MAXLEN)
