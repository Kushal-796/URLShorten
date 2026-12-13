"""Pytest fixtures for integration tests against real PostgreSQL and Redis."""

import os
import socket
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager

import httpx
import psycopg
import pytest
import redis.asyncio as aioredis
from alembic import command
from alembic.config import Config

from app.config import Settings
from app.db import create_db_pool
from app.main import create_app

DEFAULT_TEST_DATABASE_URL = "postgresql://postgres:postgres@localhost:5432/urlshortener"
DEFAULT_TEST_REDIS_URL = "redis://localhost:6379/0"


def get_closed_port() -> int:
    """Allocate and immediately close an ephemeral TCP port to simulate a stopped service."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


@pytest.fixture(scope="session")
def test_database_url() -> str:
    return os.environ.get("DATABASE_URL", DEFAULT_TEST_DATABASE_URL)


@pytest.fixture(scope="session")
def test_redis_url() -> str:
    return os.environ.get("REDIS_URL", DEFAULT_TEST_REDIS_URL)


@pytest.fixture(scope="session", autouse=True)
def apply_migrations(test_database_url: str) -> None:
    """Run Alembic migrations once against the real test PostgreSQL database."""
    os.environ["DATABASE_URL"] = test_database_url
    alembic_cfg = Config("alembic.ini")
    command.upgrade(alembic_cfg, "head")


@pytest.fixture(autouse=True)
async def clean_state(test_database_url: str, test_redis_url: str) -> AsyncIterator[None]:
    """Reset PostgreSQL tables and Redis database before each test."""
    async with await psycopg.AsyncConnection.connect(test_database_url) as conn:
        await conn.execute("TRUNCATE TABLE click_hourly, click_events, urls RESTART IDENTITY")

    redis_conn = aioredis.from_url(test_redis_url, decode_responses=True)
    try:
        await redis_conn.flushdb()
    finally:
        await redis_conn.aclose()

    yield


@pytest.fixture
def make_settings(test_database_url: str, test_redis_url: str) -> Callable[..., Settings]:
    """Factory for test Settings instances with optional overrides."""

    def _factory(**overrides) -> Settings:
        defaults = {
            "database_url": test_database_url,
            "redis_url": test_redis_url,
            "base_url": "http://testserver",
            "redis_timeout_seconds": 0.2,
            "db_connect_timeout_seconds": 2.0,
        }
        defaults.update(overrides)
        return Settings(**defaults)

    return _factory


@pytest.fixture
def app_client_factory(
    make_settings: Callable[..., Settings],
):
    """Create an async httpx client bound to a FastAPI app with active lifespan."""

    @asynccontextmanager
    async def _create(**setting_overrides) -> AsyncIterator[httpx.AsyncClient]:
        settings = make_settings(**setting_overrides)
        application = create_app(settings=settings)
        async with application.router.lifespan_context(application):
            transport = httpx.ASGITransport(app=application)
            async with httpx.AsyncClient(
                transport=transport,
                base_url="http://testserver",
                follow_redirects=False,
            ) as client:
                yield client

    return _create


@pytest.fixture
async def client(app_client_factory) -> AsyncIterator[httpx.AsyncClient]:
    """Default async test client wired to real PostgreSQL and Redis."""
    async with app_client_factory() as test_client:
        yield test_client


@pytest.fixture
async def redis_client(test_redis_url: str) -> AsyncIterator[aioredis.Redis]:
    """Direct async Redis client for inspecting cache keys and stream entries."""
    conn = aioredis.from_url(test_redis_url, decode_responses=True)
    try:
        yield conn
    finally:
        await conn.aclose()


@pytest.fixture
async def db_conn(test_database_url: str) -> AsyncIterator[psycopg.AsyncConnection]:
    """Direct async PostgreSQL connection for seeding and verifying analytics rows."""
    async with await psycopg.AsyncConnection.connect(
        test_database_url, autocommit=True
    ) as conn:
        yield conn


@pytest.fixture
async def db_pool(make_settings: Callable[..., Settings]):
    """Async PostgreSQL connection pool for worker/cleanup integration tests."""
    pool = create_db_pool(make_settings())
    await pool.open(wait=True)
    try:
        yield pool
    finally:
        await pool.close()
