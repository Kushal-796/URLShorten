"""Async Redis client helpers."""

import redis.asyncio as aioredis

from app.config import Settings


def create_redis_client(settings: Settings) -> aioredis.Redis:
    """Create an async Redis client configured with short timeouts."""
    return aioredis.from_url(
        settings.redis_url,
        socket_timeout=settings.redis_timeout_seconds,
        socket_connect_timeout=settings.redis_timeout_seconds,
        decode_responses=True,
    )
