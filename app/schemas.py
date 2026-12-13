"""Pydantic schemas for request validation and API responses."""

from datetime import datetime
from urllib.parse import urlsplit

from pydantic import BaseModel, Field, field_validator


class ShortenRequest(BaseModel):
    """Request body for POST /shorten."""

    url: str = Field(..., min_length=1, max_length=2048)
    ttl_seconds: int | None = Field(default=None)

    @field_validator("url")
    @classmethod
    def validate_http_url(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned or any(ch.isspace() for ch in cleaned):
            raise ValueError("URL must not be empty or contain whitespace")
        parsed = urlsplit(cleaned)
        if parsed.scheme.lower() not in {"http", "https"}:
            raise ValueError("URL scheme must be http or https")
        if not parsed.netloc:
            raise ValueError("URL must include a valid host")
        return cleaned


class ShortenResponse(BaseModel):
    """Response body for POST /shorten."""

    code: str
    short_url: str
    original_url: str
    created_at: datetime
    expires_at: datetime


class ReferrerStat(BaseModel):
    """Aggregated click count for a single referrer."""

    referrer: str
    clicks: int


class StatsResponse(BaseModel):
    """Analytics response body for GET /stats/{code}."""

    code: str
    original_url: str
    created_at: datetime
    expires_at: datetime
    total_clicks: int
    last_24h_clicks: int
    top_referrers: list[ReferrerStat]
