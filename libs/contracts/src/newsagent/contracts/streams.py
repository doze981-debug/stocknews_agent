"""Redis stream names shared by all services."""

JOBS = "news.jobs"
RAW = "news.raw"
LINKS = "news.links"
ENRICHED = "news.enriched"
ALERTS = "news.alerts"
DLQ = "news.dlq"

MAXLEN = 100_000  # approximate trim (XADD MAXLEN ~)
