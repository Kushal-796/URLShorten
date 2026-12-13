"""Phase 2 integration tests for the Redis Streams click worker and cleanup."""

import asyncio
import os
import subprocess
import sys
from datetime import datetime, timedelta, timezone

from app.cleanup import run_cleanup
from app.worker import (
    ensure_consumer_group,
    persist_click_batch,
    run_worker_iteration,
)


async def test_worker_ingests_clicks_and_updates_stats(
    client, db_pool, redis_client, make_settings
) -> None:
    create_resp = await client.post(
        "/shorten",
        json={"url": "https://example.com/worker-e2e", "ttl_seconds": 3600},
    )
    code = create_resp.json()["code"]

    for ref in [
        "https://github.com",
        "https://github.com",
        "https://news.ycombinator.com",
    ]:
        resp = await client.get(f"/{code}", headers={"Referer": ref})
        assert resp.status_code == 302

    settings = make_settings(worker_block_ms=50)
    await ensure_consumer_group(
        redis_client, settings.redis_click_stream, settings.redis_consumer_group
    )
    processed = await run_worker_iteration(
        db_pool, redis_client, settings, "test-worker-1"
    )
    assert processed == 3

    pending = await redis_client.xpending(
        settings.redis_click_stream, settings.redis_consumer_group
    )
    assert pending["pending"] == 0

    stats_resp = await client.get(f"/stats/{code}")
    assert stats_resp.status_code == 200
    stats = stats_resp.json()
    assert stats["total_clicks"] == 3
    assert stats["last_24h_clicks"] == 3
    assert stats["top_referrers"] == [
        {"referrer": "https://github.com", "clicks": 2},
        {"referrer": "https://news.ycombinator.com", "clicks": 1},
    ]


async def test_worker_redelivery_is_idempotent_without_double_counting(
    client, db_pool, db_conn, redis_client, make_settings
) -> None:
    create_resp = await client.post(
        "/shorten",
        json={"url": "https://example.com/idempotent", "ttl_seconds": 3600},
    )
    code = create_resp.json()["code"]

    for _ in range(4):
        assert (await client.get(f"/{code}")).status_code == 302

    settings = make_settings(worker_block_ms=50, worker_claim_idle_ms=10)
    await ensure_consumer_group(
        redis_client, settings.redis_click_stream, settings.redis_consumer_group
    )

    # Simulate a crash after DB commit and BEFORE XACK:
    resp = await redis_client.xreadgroup(
        groupname=settings.redis_consumer_group,
        consumername="crashed-worker",
        streams={settings.redis_click_stream: ">"},
        count=10,
    )
    _, batch = resp[0]
    ack_ids, inserted = await persist_click_batch(db_pool, batch)
    assert len(ack_ids) == 4
    assert inserted == 4

    await asyncio.sleep(0.03)

    # Recovery worker reclaims via XAUTOCLAIM and redelivers the exact same event_ids.
    reclaimed = await run_worker_iteration(
        db_pool, redis_client, settings, "recovery-worker"
    )
    assert reclaimed == 0

    pending = await redis_client.xpending(
        settings.redis_click_stream, settings.redis_consumer_group
    )
    assert pending["pending"] == 0

    cur = await db_conn.execute(
        "SELECT COUNT(*) FROM click_events WHERE code = %s", (code,)
    )
    assert (await cur.fetchone())[0] == 4

    cur = await db_conn.execute(
        "SELECT COALESCE(SUM(clicks), 0) FROM click_hourly WHERE code = %s", (code,)
    )
    assert (await cur.fetchone())[0] == 4


async def test_worker_xautoclaim_recovers_dead_worker_messages(
    client, db_pool, db_conn, redis_client, make_settings
) -> None:
    create_resp = await client.post(
        "/shorten",
        json={"url": "https://example.com/autoclaim", "ttl_seconds": 3600},
    )
    code = create_resp.json()["code"]
    for _ in range(5):
        assert (await client.get(f"/{code}")).status_code == 302

    settings = make_settings(worker_block_ms=50, worker_claim_idle_ms=15)
    await ensure_consumer_group(
        redis_client, settings.redis_click_stream, settings.redis_consumer_group
    )

    # Dead worker pulls messages into its PEL and dies before persisting/ACKing.
    dead_batch = await redis_client.xreadgroup(
        groupname=settings.redis_consumer_group,
        consumername="dead-worker",
        streams={settings.redis_click_stream: ">"},
        count=10,
    )
    assert len(dead_batch[0][1]) == 5

    await asyncio.sleep(0.03)

    processed = await run_worker_iteration(
        db_pool, redis_client, settings, "live-worker"
    )
    assert processed == 5

    pending = await redis_client.xpending(
        settings.redis_click_stream, settings.redis_consumer_group
    )
    assert pending["pending"] == 0

    cur = await db_conn.execute(
        "SELECT COALESCE(SUM(clicks), 0) FROM click_hourly WHERE code = %s", (code,)
    )
    assert (await cur.fetchone())[0] == 5


async def test_worker_kill_and_restart_across_10000_clicks(
    client, db_conn, redis_client, test_database_url, test_redis_url
) -> None:
    create_resp = await client.post(
        "/shorten",
        json={"url": "https://example.com/ten-k", "ttl_seconds": 3600},
    )
    code = create_resp.json()["code"]

    total_clicks = 10_000
    now_iso = datetime.now(timezone.utc).isoformat()
    pipe = redis_client.pipeline(transaction=False)
    for i in range(total_clicks):
        pipe.xadd(
            "clicks",
            {
                "code": code,
                "clicked_at": now_iso,
                "referrer": "https://k6.io" if i % 2 == 0 else "",
                "user_agent": "k6-load-test",
            },
        )
        if (i + 1) % 1000 == 0:
            await pipe.execute()
            pipe = redis_client.pipeline(transaction=False)
    await pipe.execute()

    env = os.environ.copy()
    env.update(
        {
            "DATABASE_URL": test_database_url,
            "REDIS_URL": test_redis_url,
            "WORKER_BATCH_SIZE": "250",
            "WORKER_BLOCK_MS": "100",
            "WORKER_CLAIM_IDLE_MS": "150",
            "WORKER_METRICS_PORT": "19101",
            "WORKER_CONSUMER_NAME": "worker-1",
        }
    )

    proc1 = subprocess.Popen([sys.executable, "-m", "app.worker"], env=env)
    try:
        # Wait until worker-1 has committed at least some clicks, then SIGKILL mid-stream.
        for _ in range(50):
            cur = await db_conn.execute(
                "SELECT COALESCE(SUM(clicks), 0) FROM click_hourly WHERE code = %s",
                (code,),
            )
            current = (await cur.fetchone())[0]
            if current >= 500:
                break
            await asyncio.sleep(0.05)
        proc1.kill()
        proc1.wait(timeout=5)
    finally:
        if proc1.poll() is None:
            proc1.kill()

    # Restart a new worker instance to finish remaining stream entries + XAUTOCLAIM any PEL.
    env["WORKER_METRICS_PORT"] = "19102"
    env["WORKER_CONSUMER_NAME"] = "worker-2"
    proc2 = subprocess.Popen([sys.executable, "-m", "app.worker"], env=env)
    try:
        for _ in range(150):
            cur = await db_conn.execute(
                "SELECT COALESCE(SUM(clicks), 0) FROM click_hourly WHERE code = %s",
                (code,),
            )
            hourly_sum = (await cur.fetchone())[0]
            pending_info = await redis_client.xpending("clicks", "click_workers")
            if hourly_sum == total_clicks and pending_info["pending"] == 0:
                break
            await asyncio.sleep(0.1)
    finally:
        proc2.terminate()
        try:
            proc2.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc2.kill()

    cur = await db_conn.execute(
        "SELECT COUNT(*) FROM click_events WHERE code = %s", (code,)
    )
    assert (await cur.fetchone())[0] == total_clicks

    cur = await db_conn.execute(
        "SELECT COALESCE(SUM(clicks), 0) FROM click_hourly WHERE code = %s", (code,)
    )
    assert (await cur.fetchone())[0] == total_clicks


async def test_cleanup_prunes_expired_urls_and_old_clicks(
    db_conn, make_settings
) -> None:
    now = datetime.now(timezone.utc)
    old_time = now - timedelta(days=40)
    old_hour = old_time.replace(minute=0, second=0, microsecond=0)

    await db_conn.execute(
        """
        INSERT INTO urls (code, original_url, created_at, expires_at)
        VALUES
            ('expired1', 'https://example.com/old', %s, %s),
            ('active1', 'https://example.com/live', %s, %s)
        """,
        (old_time, now - timedelta(hours=1), now, now + timedelta(hours=24)),
    )
    await db_conn.execute(
        """
        INSERT INTO click_events (event_id, code, clicked_at, referrer, user_agent)
        VALUES
            ('1-0', 'active1', %s, 'https://a.com', 'ua'),
            ('2-0', 'active1', %s, 'https://b.com', 'ua')
        """,
        (old_time, now),
    )
    await db_conn.execute(
        """
        INSERT INTO click_hourly (code, hour, clicks)
        VALUES ('active1', %s, 10)
        """,
        (old_hour,),
    )

    deleted_urls, deleted_clicks = await run_cleanup(
        make_settings(cleanup_expired_grace_hours=0, cleanup_click_retention_days=30)
    )
    assert deleted_urls == 1
    assert deleted_clicks == 1

    cur = await db_conn.execute("SELECT code FROM urls ORDER BY code")
    assert [row[0] for row in await cur.fetchall()] == ["active1"]

    cur = await db_conn.execute("SELECT event_id FROM click_events")
    assert [row[0] for row in await cur.fetchall()] == ["2-0"]

    cur = await db_conn.execute("SELECT clicks FROM click_hourly WHERE code = 'active1'")
    assert (await cur.fetchone())[0] == 10
