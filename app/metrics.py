"""Prometheus metrics definitions."""

from prometheus_client import Counter, Histogram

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
