"""Redis Streams click worker with idempotent batch ingestion and XAUTOCLAIM recovery."""

import asyncio
import logging
import signal
from datetime import datetime, timezone

import redis.asyncio as aioredis
from prometheus_client import start_http_server
from psycopg_pool import AsyncConnectionPool
from redis.exceptions import RedisError, ResponseError

from app.config import Settings, get_settings
from app.db import create_db_pool
from app.metrics import (
    WORKER_BATCH_ERRORS_TOTAL,
    WORKER_EVENTS_DEDUPLICATED_TOTAL,
    WORKER_EVENTS_PROCESSED_TOTAL,
    WORKER_EVENTS_RECLAIMED_TOTAL,
    WORKER_STREAM_LAG,
)

logger = logging.getLogger(__name__)


def create_worker_redis_client(settings: Settings) -> aioredis.Redis:
    """Create a Redis client with socket timeout exceeding XREADGROUP block duration."""
    socket_timeout = max(
        settings.worker_redis_timeout_seconds,
        (settings.worker_block_ms / 1000.0) + 2.0,
    )
    return aioredis.from_url(
        settings.redis_url,
        socket_timeout=socket_timeout,
        socket_connect_timeout=settings.db_connect_timeout_seconds,
        decode_responses=True,
    )


async def ensure_consumer_group(
    redis_client: aioredis.Redis,
    stream: str,
    group: str,
) -> None:
    """Create the consumer group from stream start if it does not already exist."""
    try:
        await redis_client.xgroup_create(
            name=stream,
            groupname=group,
            id="0",
            mkstream=True,
        )
    except ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise


async def persist_click_batch(
    pool: AsyncConnectionPool,
    entries: list[tuple[str, dict[str, str] | None]],
) -> tuple[list[str], int]:
    """Insert click events and update hourly counts in one atomic transaction.

    Returns (ack_ids, newly_inserted_count). Redelivered event_ids hit
    ON CONFLICT (event_id) DO NOTHING and are excluded from click_hourly updates.
    """
    if not entries:
        return [], 0

    ack_ids: list[str] = []
    event_ids: list[str] = []
    codes: list[str] = []
    clicked_ats: list[datetime] = []
    referrers: list[str] = []
    user_agents: list[str] = []

    for event_id, fields in entries:
        ack_ids.append(event_id)
        if not fields:
            continue
        code = fields.get("code")
        clicked_at_raw = fields.get("clicked_at")
        if not code or not clicked_at_raw:
            logger.warning("Skipping malformed click entry id=%s fields=%s", event_id, fields)
            continue
        try:
            clicked_at = datetime.fromisoformat(clicked_at_raw)
        except ValueError:
            logger.warning("Skipping invalid timestamp id=%s value=%s", event_id, clicked_at_raw)
            continue
        if clicked_at.tzinfo is None:
            clicked_at = clicked_at.replace(tzinfo=timezone.utc)

        event_ids.append(event_id)
        codes.append(code)
        clicked_ats.append(clicked_at)
        referrers.append(fields.get("referrer", ""))
        user_agents.append(fields.get("user_agent", ""))

    if not event_ids:
        return ack_ids, 0

    async with pool.connection() as conn:
        async with conn.transaction():
            async with conn.cursor() as cur:
                await cur.execute(
                    """
                    WITH inserted AS (
                        INSERT INTO click_events (
                            event_id, code, clicked_at, referrer, user_agent
                        )
                        SELECT
                            t.event_id,
                            t.code,
                            t.clicked_at,
                            NULLIF(t.referrer, ''),
                            NULLIF(t.user_agent, '')
                        FROM UNNEST(
                            %s::text[],
                            %s::varchar[],
                            %s::timestamptz[],
                            %s::text[],
                            %s::text[]
                        ) AS t(event_id, code, clicked_at, referrer, user_agent)
                        ON CONFLICT (event_id) DO NOTHING
                        RETURNING
                            code,
                            date_trunc('hour', clicked_at AT TIME ZONE 'UTC')
                                AT TIME ZONE 'UTC' AS hour
                    ),
                    hourly AS (
                        SELECT code, hour, COUNT(*)::BIGINT AS delta
                        FROM inserted
                        GROUP BY code, hour
                    ),
                    upserted AS (
                        INSERT INTO click_hourly (code, hour, clicks)
                        SELECT code, hour, delta
                        FROM hourly
                        ON CONFLICT (code, hour) DO UPDATE
                            SET clicks = click_hourly.clicks + EXCLUDED.clicks
                    )
                    SELECT COALESCE((SELECT SUM(delta) FROM hourly), 0)::BIGINT;
                    """,
                    (event_ids, codes, clicked_ats, referrers, user_agents),
                )
                row = await cur.fetchone()

    inserted_count = int(row[0]) if row else 0
    return ack_ids, inserted_count


async def process_entries(
    pool: AsyncConnectionPool,
    redis_client: aioredis.Redis,
    stream: str,
    group: str,
    entries: list[tuple[str, dict[str, str] | None]],
) -> int:
    """Persist a batch to Postgres, then XACK only after the transaction commits."""
    if not entries:
        return 0

    ack_ids, inserted_count = await persist_click_batch(pool, entries)
    if ack_ids:
        # XACK executes strictly after persist_click_batch commits its DB transaction.
        await redis_client.xack(stream, group, *ack_ids)

    valid_count = sum(1 for _, fields in entries if fields and fields.get("code") and fields.get("clicked_at"))
    dedup_count = max(0, valid_count - inserted_count)
    if inserted_count:
        WORKER_EVENTS_PROCESSED_TOTAL.inc(inserted_count)
    if dedup_count:
        WORKER_EVENTS_DEDUPLICATED_TOTAL.inc(dedup_count)
    return inserted_count


async def _update_stream_lag(
    redis_client: aioredis.Redis,
    stream: str,
    group: str,
) -> None:
    try:
        groups = await redis_client.xinfo_groups(stream)
    except (RedisError, TimeoutError, OSError):
        return

    for info in groups:
        if info.get("name") == group:
            pending = int(info.get("pending") or 0)
            lag = int(info.get("lag") or 0)
            WORKER_STREAM_LAG.set(pending + lag)
            return


async def run_worker_iteration(
    pool: AsyncConnectionPool,
    redis_client: aioredis.Redis,
    settings: Settings,
    consumer_name: str,
    *,
    drain_own_pending: bool = False,
) -> int:
    """Run one cycle: optional own-pending drain, XAUTOCLAIM, and XREADGROUP."""
    stream = settings.redis_click_stream
    group = settings.redis_consumer_group
    processed = 0

    if drain_own_pending:
        while True:
            pending_resp = await redis_client.xreadgroup(
                groupname=group,
                consumername=consumer_name,
                streams={stream: "0"},
                count=settings.worker_batch_size,
            )
            if not pending_resp:
                break
            _, batch = pending_resp[0]
            if not batch:
                break
            processed += await process_entries(pool, redis_client, stream, group, batch)

    # Reclaim idle messages abandoned by crashed/killed workers.
    start_id = "0-0"
    while True:
        claim_resp = await redis_client.xautoclaim(
            name=stream,
            groupname=group,
            consumername=consumer_name,
            min_idle_time=settings.worker_claim_idle_ms,
            start_id=start_id,
            count=settings.worker_batch_size,
        )
        next_start_id, claimed = claim_resp[0], claim_resp[1]
        if claimed:
            WORKER_EVENTS_RECLAIMED_TOTAL.inc(len(claimed))
            processed += await process_entries(pool, redis_client, stream, group, claimed)
        if not claimed or next_start_id == "0-0":
            break
        start_id = next_start_id

    # Read newly arriving stream entries.
    resp = await redis_client.xreadgroup(
        groupname=group,
        consumername=consumer_name,
        streams={stream: ">"},
        count=settings.worker_batch_size,
        block=settings.worker_block_ms,
    )
    if resp:
        _, new_entries = resp[0]
        if new_entries:
            processed += await process_entries(pool, redis_client, stream, group, new_entries)

    await _update_stream_lag(redis_client, stream, group)
    return processed


async def run_worker(settings: Settings | None = None) -> None:
    """Run the click worker loop until SIGTERM or SIGINT."""
    cfg = settings or get_settings()
    consumer_name = cfg.resolved_worker_consumer_name

    start_http_server(cfg.worker_metrics_port)
    logger.info(
        "Click worker starting: consumer=%s group=%s stream=%s metrics_port=%d",
        consumer_name,
        cfg.redis_consumer_group,
        cfg.redis_click_stream,
        cfg.worker_metrics_port,
    )

    pool = create_db_pool(cfg)
    await pool.open(wait=True)
    redis_client = create_worker_redis_client(cfg)

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    first_iteration = True
    try:
        while not stop_event.is_set():
            try:
                await ensure_consumer_group(
                    redis_client, cfg.redis_click_stream, cfg.redis_consumer_group
                )
                await run_worker_iteration(
                    pool,
                    redis_client,
                    cfg,
                    consumer_name,
                    drain_own_pending=first_iteration,
                )
                first_iteration = False
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                WORKER_BATCH_ERRORS_TOTAL.inc()
                logger.exception("Click worker iteration failed: %s", exc)
                await asyncio.sleep(0.5)
    finally:
        await redis_client.aclose()
        await pool.close()
        logger.info("Click worker stopped cleanly")


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
    asyncio.run(run_worker())


if __name__ == "__main__":
    main()
