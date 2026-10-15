"""Prometheus metrics shared by all services."""

from prometheus_client import Counter, Gauge, Histogram

ARTICLES_FETCHED = Counter("articles_fetched", "Articles fetched from providers", ["provider"])
PROVIDER_ERRORS = Counter("provider_errors", "Provider fetch errors", ["provider"])
CIRCUIT_OPEN = Gauge("circuit_open", "1 if the provider circuit breaker is open", ["provider"])
CONSUMER_LAG = Gauge("consumer_lag", "Pending messages per stream/group", ["stream", "group"])
DLQ_DEPTH = Gauge("dlq_depth", "Messages in the dead-letter stream")
ENRICH_LATENCY_S = Histogram(
    "enrich_latency_s",
    "Seconds from ingestion to enrichment",
    buckets=(5, 15, 30, 60, 120, 300, 600, 1800),
)
LLM_COST_USD_TODAY = Gauge(
    "llm_cost_usd_today",
    "LLM spend today (UTC) in USD; user='all' is the global budget",
    ["user"],
)
DEDUP_EXACT = Counter("dedup_exact", "Exact duplicates dropped")
DEDUP_NEAR = Counter("dedup_near", "Near duplicates detected")
MESSAGES_PROCESSED = Counter(
    "messages_processed", "Stream messages processed", ["stream", "result"]
)
NETGUARD_INTERNAL = Counter(
    "netguard_internal_service",
    "Outbound HTTP requests allowed through NETGUARD_INTERNAL_SERVICES",
    ["service"],
)
NETGUARD_BLOCKED = Counter(
    "netguard_blocked",
    "Outbound HTTP requests blocked by netguard",
    ["reason"],  # scheme, port, private_ip, dns_error, redirect_limit, too_large,
    # invalid_url, encoding
)
PROFILES_CREATED = Counter(
    "profiles_created", "Topic profiles saved by the profiler", ["created_by"]
)
PROFILER_DURATION_S = Histogram(
    "profiler_duration_seconds",
    "Seconds to handle one profile request (LLM + validation + dry-run + activation)",
    buckets=(1, 5, 10, 20, 30, 45, 60, 90, 120, 180),
)
SCHEDULER_JOBS = Counter(
    "scheduler_jobs",
    "Jobs published by the DB-driven scheduler",
    ["kind"],  # source, query, report
)
SCHEDULER_TICK_ERRORS = Counter(
    "scheduler_tick_errors",
    "Scheduler tick steps that failed (rolled back, retried on the next tick)",
    ["kind"],
)
SOURCE_FETCH_TOTAL = Counter(
    "source_fetch",
    "Catalog source fetches recorded by the ingestor",
    ["source_id", "status"],  # status: ok, error
)
OPS_NOTIFICATIONS = Counter(
    "ops_notifications",
    "Source health notifications handled by sink_alert, by new status and outcome",
    ["new_status", "result"],  # result: sent, deduped, no_recipients, failed
)
SOURCES_DEGRADED = Gauge("sources_degraded", "Catalog sources currently in status 'degraded'")
TOPICS_ACTIVE = Gauge("topics_active", "Active topics with a profile in the registry snapshot")
REPORTS_TOTAL = Counter(
    "reports",
    "Topic reports persisted by the reporter, by final status",
    ["status"],  # sent, empty, failed
)
REPORT_ITEMS = Histogram(
    "report_items",
    "Items per persisted topic report",
    buckets=(0, 1, 3, 5, 10, 15, 20, 25),
)
FEEDBACK_TOTAL = Counter(
    "feedback",
    "Votes recorded through the API and signed email links",
    ["vote"],  # up, down
)
