"""Application configuration loaded from environment variables."""

import os
import socket
from functools import lru_cache
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime settings for the URL shortener API and worker."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    database_url: str = "postgresql://postgres:postgres@localhost:5432/urlshortener"
    redis_url: str = "redis://localhost:6379/0"
    base_url: str = "http://localhost:8000"

    cache_enabled: bool = True
    cache_max_ttl_seconds: int = 86400
    negative_cache_ttl_seconds: int = 60
    redis_timeout_seconds: float = 0.2
    redis_click_stream: str = "clicks"
    redis_consumer_group: str = "click_workers"

    worker_consumer_name: str = ""
    worker_batch_size: int = 500
    worker_block_ms: int = 1000
    worker_claim_idle_ms: int = 5000
    worker_redis_timeout_seconds: float = 5.0
    worker_metrics_port: int = 9100

    cleanup_expired_grace_hours: int = 0
    cleanup_click_retention_days: int = 30

    db_pool_min_size: int = 2
    db_pool_max_size: int = 10
    db_connect_timeout_seconds: float = 3.0

    short_code_length: int = 7
    default_ttl_seconds: int = 7 * 86400
    min_ttl_seconds: int = 1
    max_ttl_seconds: int = 365 * 86400

    @property
    def resolved_worker_consumer_name(self) -> str:
        """Return an explicit or host/pid-unique consumer name."""
        if self.worker_consumer_name:
            return self.worker_consumer_name
        return f"{socket.gethostname()}-{os.getpid()}"

    @property
    def sqlalchemy_database_url(self) -> str:
        """Return a SQLAlchemy-compatible psycopg v3 connection URI for Alembic."""
        url = self.database_url
        if url.startswith("postgres://"):
            return "postgresql+psycopg://" + url[len("postgres://") :]
        if url.startswith("postgresql://"):
            return "postgresql+psycopg://" + url[len("postgresql://") :]
        return url


@lru_cache
def get_settings() -> Settings:
    """Return cached application settings."""
    return Settings()
