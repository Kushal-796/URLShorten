"""Async PostgreSQL connection pool helpers."""

import math
from psycopg_pool import AsyncConnectionPool

from app.config import Settings


def create_db_pool(settings: Settings) -> AsyncConnectionPool:
    """Create an unopened async psycopg connection pool."""
    connect_timeout = max(1, math.ceil(settings.db_connect_timeout_seconds))
    return AsyncConnectionPool(
        conninfo=settings.database_url,
        min_size=settings.db_pool_min_size,
        max_size=settings.db_pool_max_size,
        timeout=settings.db_connect_timeout_seconds,
        open=False,
        kwargs={"connect_timeout": connect_timeout},
    )
