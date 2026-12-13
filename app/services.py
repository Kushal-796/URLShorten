"""Core URL shortening, redirect resolution, caching, and stats services."""

import json
import logging
import secrets
import string
from datetime import datetime, timedelta, timezone

import psycopg
import redis.asyncio as aioredis
from fastapi import HTTPException, status
from psycopg_pool import AsyncConnectionPool
from redis.exceptions import RedisError

from app.config import Settings
from app.metrics import (
    CACHE_REQUESTS_TOTAL,
    CLICKS_DROPPED_TOTAL,
    CLICKS_RECORDED_TOTAL,
)
from app.schemas import ReferrerStat, ShortenResponse, StatsResponse

logger = logging.getLogger(__name__)

CODE_ALPHABET = string.ascii_letters + string.digits
MAX_COLLISION_RETRIES = 5
MAX_HEADER_LENGTH = 512


def generate_short_code(length: int) -> str:
    """Generate a cryptographically random base62 short code."""
    return "".join(secrets.choice(CODE_ALPHABET) for _ in range(length))


def compute_cache_ttl_ms(
    expires_at: datetime,
    max_ttl_seconds: int,
    now: datetime | None = None,
) -> int:
    """Compute cache TTL in milliseconds as min(max_ttl_seconds, time until expiry)."""
    current = now or datetime.now(timezone.utc)
    remaining_ms = int((expires_at - current).total_seconds() * 1000)
    max_ms = max_ttl_seconds * 1000
    return min(max_ms, remaining_ms)


def _cache_key(code: str) -> str:
    return f"url:{code}"


async def shorten_url(
    pool: AsyncConnectionPool,
    settings: Settings,
    original_url: str,
    ttl_seconds: int | None,
) -> ShortenResponse:
    """Create a shortened URL with a random code and collision retry."""
    effective_ttl = settings.default_ttl_seconds if ttl_seconds is None else ttl_seconds
    if effective_ttl < settings.min_ttl_seconds or effective_ttl > settings.max_ttl_seconds:
        raise HTTPException(
            status_code=422,
            detail=(
                f"ttl_seconds must be between {settings.min_ttl_seconds} "
                f"and {settings.max_ttl_seconds}"
            ),
        )

    now = datetime.now(timezone.utc)
    expires_at = now + timedelta(seconds=effective_ttl)

    for _ in range(MAX_COLLISION_RETRIES):
        code = generate_short_code(settings.short_code_length)
        try:
            async with pool.connection() as conn:
                async with conn.cursor() as cur:
                    await cur.execute(
                        """
                        INSERT INTO urls (code, original_url, created_at, expires_at)
                        VALUES (%s, %s, %s, %s)
                        RETURNING code, original_url, created_at, expires_at
                        """,
                        (code, original_url, now, expires_at),
                    )
                    row = await cur.fetchone()
            assert row is not None
            saved_code, saved_url, saved_created_at, saved_expires_at = row
            short_url = f"{settings.base_url.rstrip('/')}/{saved_code}"
            return ShortenResponse(
                code=saved_code,
                short_url=short_url,
                original_url=saved_url,
                created_at=saved_created_at,
                expires_at=saved_expires_at,
            )
        except psycopg.errors.UniqueViolation:
            continue

    raise HTTPException(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        detail="Failed to allocate a unique short code after retries",
    )


async def _safe_redis_delete(redis_client: aioredis.Redis, key: str) -> None:
    try:
        await redis_client.delete(key)
    except (RedisError, TimeoutError, OSError) as exc:
        logger.warning("Redis delete failed for key=%s: %s", key, exc)


async def _safe_redis_set_negative(
    redis_client: aioredis.Redis,
    key: str,
    ttl_seconds: int,
) -> None:
    try:
        await redis_client.set(key, json.dumps({"not_found": True}), ex=ttl_seconds)
    except (RedisError, TimeoutError, OSError) as exc:
        logger.warning("Redis negative cache set failed for key=%s: %s", key, exc)


async def resolve_url_and_record_click(
    pool: AsyncConnectionPool,
    redis_client: aioredis.Redis,
    settings: Settings,
    code: str,
    referrer: str | None,
    user_agent: str | None,
) -> str | None:
    """Resolve a short code using cache-aside + Postgres fallback, then XADD click."""
    now = datetime.now(timezone.utc)
    key = _cache_key(code)
    original_url: str | None = None
    cache_hit = False

    if settings.cache_enabled:
        try:
            cached_raw = await redis_client.get(key)
        except (RedisError, TimeoutError, OSError) as exc:
            CACHE_REQUESTS_TOTAL.labels(result="error").inc()
            logger.warning("Redis cache read failed for code=%s: %s", code, exc)
            cached_raw = None
        else:
            if cached_raw is not None:
                try:
                    payload = json.loads(cached_raw)
                except (json.JSONDecodeError, TypeError):
                    payload = None

                if payload and payload.get("not_found"):
                    CACHE_REQUESTS_TOTAL.labels(result="negative_hit").inc()
                    return None

                if payload and "original_url" in payload and "expires_at" in payload:
                    expires_at = datetime.fromisoformat(payload["expires_at"])
                    if expires_at <= now:
                        CACHE_REQUESTS_TOTAL.labels(result="expired").inc()
                        await _safe_redis_delete(redis_client, key)
                        return None
                    CACHE_REQUESTS_TOTAL.labels(result="hit").inc()
                    original_url = payload["original_url"]
                    cache_hit = True
            else:
                CACHE_REQUESTS_TOTAL.labels(result="miss").inc()
    else:
        CACHE_REQUESTS_TOTAL.labels(result="bypass").inc()

    if not cache_hit:
        async with pool.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    """
                    SELECT original_url, expires_at
                    FROM urls
                    WHERE code = %s
                    """,
                    (code,),
                )
                row = await cur.fetchone()

        if row is None:
            if settings.cache_enabled:
                await _safe_redis_set_negative(
                    redis_client, key, settings.negative_cache_ttl_seconds
                )
            return None

        db_original_url, db_expires_at = row
        if db_expires_at <= now:
            if settings.cache_enabled:
                await _safe_redis_set_negative(
                    redis_client, key, settings.negative_cache_ttl_seconds
                )
            return None

        original_url = db_original_url
        if settings.cache_enabled:
            ttl_ms = compute_cache_ttl_ms(
                db_expires_at, settings.cache_max_ttl_seconds, now=now
            )
            if ttl_ms > 0:
                try:
                    await redis_client.set(
                        key,
                        json.dumps(
                            {
                                "original_url": original_url,
                                "expires_at": db_expires_at.isoformat(),
                            }
                        ),
                        px=ttl_ms,
                    )
                except (RedisError, TimeoutError, OSError) as exc:
                    logger.warning("Redis cache write failed for code=%s: %s", code, exc)

    # Record click asynchronously via Redis Streams; redirect must never write to Postgres.
    try:
        await redis_client.xadd(
            settings.redis_click_stream,
            {
                "code": code,
                "clicked_at": now.isoformat(),
                "referrer": (referrer or "")[:MAX_HEADER_LENGTH],
                "user_agent": (user_agent or "")[:MAX_HEADER_LENGTH],
            },
        )
        CLICKS_RECORDED_TOTAL.inc()
    except (RedisError, TimeoutError, OSError) as exc:
        CLICKS_DROPPED_TOTAL.labels(reason="redis_error").inc()
        logger.warning("Failed to append click to stream for code=%s: %s", code, exc)

    return original_url


async def get_url_stats(
    pool: AsyncConnectionPool,
    code: str,
) -> StatsResponse | None:
    """Return total clicks, last 24h clicks, and top referrers for a short code."""
    async with pool.connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                """
                SELECT code, original_url, created_at, expires_at
                FROM urls
                WHERE code = %s
                """,
                (code,),
            )
            url_row = await cur.fetchone()
            if url_row is None:
                return None

            await cur.execute(
                """
                SELECT COALESCE(SUM(clicks), 0)::BIGINT
                FROM click_hourly
                WHERE code = %s
                """,
                (code,),
            )
            total_row = await cur.fetchone()
            total_clicks = int(total_row[0]) if total_row else 0

            await cur.execute(
                """
                SELECT COUNT(*)::BIGINT
                FROM click_events
                WHERE code = %s
                  AND clicked_at >= NOW() - INTERVAL '24 hours'
                """,
                (code,),
            )
            last_24h_row = await cur.fetchone()
            last_24h_clicks = int(last_24h_row[0]) if last_24h_row else 0

            await cur.execute(
                """
                SELECT referrer, COUNT(*)::BIGINT AS clicks
                FROM click_events
                WHERE code = %s
                  AND referrer IS NOT NULL
                  AND referrer <> ''
                GROUP BY referrer
                ORDER BY clicks DESC, referrer ASC
                LIMIT 10
                """,
                (code,),
            )
            referrer_rows = await cur.fetchall()

    return StatsResponse(
        code=url_row[0],
        original_url=url_row[1],
        created_at=url_row[2],
        expires_at=url_row[3],
        total_clicks=total_clicks,
        last_24h_clicks=last_24h_clicks,
        top_referrers=[
            ReferrerStat(referrer=ref, clicks=int(cnt)) for ref, cnt in referrer_rows
        ],
    )
