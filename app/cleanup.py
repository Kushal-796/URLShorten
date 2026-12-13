"""Cleanup task to prune expired short URLs and aged raw click events."""

import asyncio
import logging

from app.config import Settings, get_settings
from app.db import create_db_pool

logger = logging.getLogger(__name__)


async def run_cleanup(settings: Settings | None = None) -> tuple[int, int]:
    """Delete expired URLs and raw click events past retention (preserving click_hourly)."""
    cfg = settings or get_settings()
    pool = create_db_pool(cfg)
    await pool.open(wait=True)
    try:
        async with pool.connection() as conn:
            async with conn.transaction():
                async with conn.cursor() as cur:
                    await cur.execute(
                        """
                        DELETE FROM urls
                        WHERE expires_at < NOW() - make_interval(hours => %s)
                        """,
                        (cfg.cleanup_expired_grace_hours,),
                    )
                    deleted_urls = cur.rowcount

                    await cur.execute(
                        """
                        DELETE FROM click_events
                        WHERE clicked_at < NOW() - make_interval(days => %s)
                        """,
                        (cfg.cleanup_click_retention_days,),
                    )
                    deleted_clicks = cur.rowcount
    finally:
        await pool.close()

    logger.info(
        "Cleanup completed: deleted_urls=%d deleted_click_events=%d",
        deleted_urls,
        deleted_clicks,
    )
    return deleted_urls, deleted_clicks


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
    asyncio.run(run_cleanup())


if __name__ == "__main__":
    main()
