"""Phase 1 integration tests against real PostgreSQL and Redis."""

import asyncio
import re
from datetime import datetime, timedelta, timezone

import pytest

from tests.conftest import get_closed_port


def _parse_metric_value(metrics_text: str, metric_line_prefix: str) -> float:
    pattern = re.compile(rf"^{re.escape(metric_line_prefix)}\s+([0-9.eE+-]+)$", re.MULTILINE)
    match = pattern.search(metrics_text)
    return float(match.group(1)) if match else 0.0


async def test_livez_succeeds_even_when_dependencies_are_down(app_client_factory) -> None:
    closed_pg_port = get_closed_port()
    closed_redis_port = get_closed_port()

    async with app_client_factory(
        database_url=f"postgresql://postgres:postgres@127.0.0.1:{closed_pg_port}/urlshortener",
        redis_url=f"redis://127.0.0.1:{closed_redis_port}/0",
        db_connect_timeout_seconds=0.5,
    ) as client:
        resp = await client.get("/livez")
        assert resp.status_code == 200
        assert resp.json() == {"status": "alive"}


async def test_readyz_checks_postgres_only(app_client_factory) -> None:
    closed_redis_port = get_closed_port()
    async with app_client_factory(
        redis_url=f"redis://127.0.0.1:{closed_redis_port}/0",
    ) as client_no_redis:
        resp = await client_no_redis.get("/readyz")
        assert resp.status_code == 200
        assert resp.json() == {"status": "ready"}

    closed_pg_port = get_closed_port()
    async with app_client_factory(
        database_url=f"postgresql://postgres:postgres@127.0.0.1:{closed_pg_port}/urlshortener",
        db_connect_timeout_seconds=0.5,
    ) as client_no_pg:
        resp = await client_no_pg.get("/readyz")
        assert resp.status_code == 503
        assert resp.json() == {"status": "not_ready"}


async def test_shorten_validates_scheme_and_ttl_bounds(client) -> None:
    ok_resp = await client.post(
        "/shorten",
        json={"url": "https://example.com/path?a=1", "ttl_seconds": 3600},
    )
    assert ok_resp.status_code == 201
    body = ok_resp.json()
    assert len(body["code"]) == 7
    assert body["short_url"] == f"http://testserver/{body['code']}"
    assert body["original_url"] == "https://example.com/path?a=1"

    http_resp = await client.post("/shorten", json={"url": "http://example.org"})
    assert http_resp.status_code == 201

    for bad_url in [
        "ftp://example.com/file",
        "javascript:alert(1)",
        "file:///etc/passwd",
        "not-a-url",
        "",
    ]:
        bad_resp = await client.post("/shorten", json={"url": bad_url})
        assert bad_resp.status_code == 422

    for bad_ttl in [0, -5, 400 * 86400]:
        bad_ttl_resp = await client.post(
            "/shorten",
            json={"url": "https://example.com", "ttl_seconds": bad_ttl},
        )
        assert bad_ttl_resp.status_code == 422


async def test_redirect_returns_302_caches_with_min_ttl_and_records_stream_click(
    client, redis_client
) -> None:
    # 1-hour link: Redis TTL must be <= 3600s (not 24h).
    short_resp = await client.post(
        "/shorten",
        json={"url": "https://example.com/1h", "ttl_seconds": 3600},
    )
    short_code = short_resp.json()["code"]

    redirect_resp = await client.get(
        f"/{short_code}",
        headers={
            "Referer": "https://news.ycombinator.com/",
            "User-Agent": "pytest-agent/1.0",
        },
    )
    assert redirect_resp.status_code == 302
    assert redirect_resp.headers["location"] == "https://example.com/1h"

    ttl = await redis_client.ttl(f"url:{short_code}")
    assert 3500 <= ttl <= 3600

    # 48-hour link: Redis TTL must be capped at 24h (86400s).
    long_resp = await client.post(
        "/shorten",
        json={"url": "https://example.com/48h", "ttl_seconds": 172800},
    )
    long_code = long_resp.json()["code"]
    long_redirect = await client.get(f"/{long_code}")
    assert long_redirect.status_code == 302

    long_ttl = await redis_client.ttl(f"url:{long_code}")
    assert 86300 <= long_ttl <= 86400

    # Verify click stream entry has metadata and no IP address.
    entries = await redis_client.xrange("clicks", "-", "+")
    assert len(entries) == 2
    _, fields = entries[0]
    assert fields["code"] == short_code
    assert fields["referrer"] == "https://news.ycombinator.com/"
    assert fields["user_agent"] == "pytest-agent/1.0"
    assert "clicked_at" in fields
    assert "ip" not in fields
    assert "ip_address" not in fields


async def test_unknown_code_is_negative_cached_for_60s(client, redis_client) -> None:
    resp = await client.get("/unknown99")
    assert resp.status_code == 404

    ttl = await redis_client.ttl("url:unknown99")
    assert 1 <= ttl <= 60

    resp2 = await client.get("/unknown99")
    assert resp2.status_code == 404


async def test_expired_link_returns_404_even_after_being_cached(
    client, redis_client
) -> None:
    create_resp = await client.post(
        "/shorten",
        json={"url": "https://example.com/ephemeral", "ttl_seconds": 1},
    )
    assert create_resp.status_code == 201
    code = create_resp.json()["code"]

    # First hit caches the link in Redis and returns 302.
    first = await client.get(f"/{code}")
    assert first.status_code == 302
    assert await redis_client.get(f"url:{code}") is not None

    # Wait past expiry; must return 404 even if cached.
    await asyncio.sleep(1.2)
    second = await client.get(f"/{code}")
    assert second.status_code == 404


async def test_redirect_works_with_redis_stopped_and_counts_dropped_clicks(
    client, app_client_factory
) -> None:
    create_resp = await client.post(
        "/shorten",
        json={"url": "https://example.com/resilient", "ttl_seconds": 3600},
    )
    assert create_resp.status_code == 201
    code = create_resp.json()["code"]

    closed_redis_port = get_closed_port()
    async with app_client_factory(
        redis_url=f"redis://127.0.0.1:{closed_redis_port}/0",
        redis_timeout_seconds=0.2,
    ) as fallback_client:
        before_metrics = (await fallback_client.get("/metrics")).text
        before_dropped = _parse_metric_value(
            before_metrics, 'clicks_dropped_total{reason="redis_error"}'
        )

        redirect_resp = await fallback_client.get(f"/{code}")
        assert redirect_resp.status_code == 302
        assert redirect_resp.headers["location"] == "https://example.com/resilient"

        after_metrics = (await fallback_client.get("/metrics")).text
        after_dropped = _parse_metric_value(
            after_metrics, 'clicks_dropped_total{reason="redis_error"}'
        )
        assert after_dropped == before_dropped + 1


async def test_cache_disabled_bypasses_redis_cache(
    client, app_client_factory, redis_client
) -> None:
    create_resp = await client.post(
        "/shorten",
        json={"url": "https://example.com/nocache", "ttl_seconds": 3600},
    )
    code = create_resp.json()["code"]

    async with app_client_factory(cache_enabled=False) as uncached_client:
        resp = await uncached_client.get(f"/{code}")
        assert resp.status_code == 302
        assert await redis_client.get(f"url:{code}") is None
        assert await redis_client.xlen("clicks") == 1


async def test_stats_returns_total_24h_and_top_referrers(client, db_conn) -> None:
    create_resp = await client.post(
        "/shorten",
        json={"url": "https://example.com/analytics", "ttl_seconds": 86400},
    )
    code = create_resp.json()["code"]

    now = datetime.now(timezone.utc)
    recent_hour = now.replace(minute=0, second=0, microsecond=0)
    old_time = now - timedelta(hours=48)
    old_hour = old_time.replace(minute=0, second=0, microsecond=0)

    await db_conn.execute(
        """
        INSERT INTO click_events (event_id, code, clicked_at, referrer, user_agent)
        VALUES
            ('1000-0', %s, %s, 'https://github.com', 'ua1'),
            ('1000-1', %s, %s, 'https://github.com', 'ua2'),
            ('1000-2', %s, %s, 'https://google.com', 'ua3'),
            ('1000-3', %s, %s, '', 'ua4')
        """,
        (code, now, code, now, code, old_time, code, now),
    )
    await db_conn.execute(
        """
        INSERT INTO click_hourly (code, hour, clicks)
        VALUES
            (%s, %s, 3),
            (%s, %s, 1)
        """,
        (code, recent_hour, code, old_hour),
    )

    stats_resp = await client.get(f"/stats/{code}")
    assert stats_resp.status_code == 200
    data = stats_resp.json()
    assert data["code"] == code
    assert data["total_clicks"] == 4
    assert data["last_24h_clicks"] == 3
    assert data["top_referrers"] == [
        {"referrer": "https://github.com", "clicks": 2},
        {"referrer": "https://google.com", "clicks": 1},
    ]

    missing_resp = await client.get("/stats/nonexistent")
    assert missing_resp.status_code == 404


async def test_metrics_endpoint_exposes_prometheus_metrics(client) -> None:
    await client.get("/livez")
    resp = await client.get("/metrics")
    assert resp.status_code == 200
    assert "http_requests_total" in resp.text
    assert "http_request_duration_seconds" in resp.text
