"""Prometheus metrics definitions."""

from prometheus_client import Counter, Gauge, Histogram

HTTP_REQUESTS_TOTAL = Counter(
    "http_requests_total",
    "Total HTTP requests handled by the API",
    ["method", "route", "status"],
)

HTTP_REQUEST_DURATION_SECONDS = Histogram(
    "http_request_duration_seconds",
    "HTTP request latency in seconds",
    ["method", "route"],
)

CACHE_REQUESTS_TOTAL = Counter(
    "cache_requests_total",
    "URL cache lookup outcomes",
    ["result"],
)

CLICKS_RECORDED_TOTAL = Counter(
    "clicks_recorded_total",
    "Total click events appended to the Redis stream",
)

CLICKS_DROPPED_TOTAL = Counter(
    "clicks_dropped_total",
    "Total click events dropped due to Redis unavailability",
    ["reason"],
)

WORKER_EVENTS_PROCESSED_TOTAL = Counter(
    "worker_events_processed_total",
    "Click events newly inserted into PostgreSQL by the worker",
)

WORKER_EVENTS_DEDUPLICATED_TOTAL = Counter(
    "worker_events_deduplicated_total",
    "Redelivered click events ignored due to duplicate event_id",
)

WORKER_EVENTS_RECLAIMED_TOTAL = Counter(
    "worker_events_reclaimed_total",
    "Pending click events reclaimed from idle/dead workers via XAUTOCLAIM",
)

WORKER_BATCH_ERRORS_TOTAL = Counter(
    "worker_batch_errors_total",
    "Errors encountered while persisting click batches",
)

WORKER_STREAM_LAG = Gauge(
    "worker_stream_lag",
    "Pending and unread lag messages in the click stream consumer group",
)
