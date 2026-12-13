"""FastAPI application factory, lifecycle management, and HTTP routes."""

import asyncio
import logging
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request, Response, status
from fastapi.responses import JSONResponse, RedirectResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from app.config import Settings, get_settings
from app.db import create_db_pool
from app.metrics import HTTP_REQUEST_DURATION_SECONDS, HTTP_REQUESTS_TOTAL
from app.redis_client import create_redis_client
from app.schemas import ShortenRequest, ShortenResponse, StatsResponse
from app.services import get_url_stats, resolve_url_and_record_click, shorten_url

logger = logging.getLogger(__name__)


def create_app(settings: Settings | None = None) -> FastAPI:
    """Create and configure the FastAPI application instance."""
    app_settings = settings or get_settings()

    @asynccontextmanager
    async def lifespan(app_instance: FastAPI):
        db_pool = create_db_pool(app_settings)
        await db_pool.open(wait=False)
        redis_client = create_redis_client(app_settings)

        app_instance.state.settings = app_settings
        app_instance.state.db_pool = db_pool
        app_instance.state.redis_client = redis_client

        try:
            yield
        finally:
            await redis_client.aclose()
            await db_pool.close()

    application = FastAPI(title="URL Shortener & Analytics", lifespan=lifespan)

    @application.middleware("http")
    async def record_http_metrics(request: Request, call_next):
        start = time.perf_counter()
        response = await call_next(request)
        duration = time.perf_counter() - start
        route_obj = request.scope.get("route")
        route_label = route_obj.path if route_obj is not None else "unmatched"
        HTTP_REQUESTS_TOTAL.labels(
            method=request.method,
            route=route_label,
            status=str(response.status_code),
        ).inc()
        HTTP_REQUEST_DURATION_SECONDS.labels(
            method=request.method,
            route=route_label,
        ).observe(duration)
        return response

    # Fixed routes MUST be declared before /{code}.
    @application.get("/livez")
    async def livez() -> dict[str, str]:
        return {"status": "alive"}

    @application.get("/readyz")
    async def readyz(request: Request) -> JSONResponse:
        pool = request.app.state.db_pool
        cfg: Settings = request.app.state.settings
        try:
            async def _check_db() -> None:
                async with pool.connection() as conn:
                    await conn.execute("SELECT 1")

            await asyncio.wait_for(_check_db(), timeout=cfg.db_connect_timeout_seconds)
        except Exception as exc:
            logger.warning("Readiness check failed: %s", exc)
            return JSONResponse(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                content={"status": "not_ready"},
            )
        return JSONResponse(status_code=status.HTTP_200_OK, content={"status": "ready"})

    @application.get("/metrics")
    async def metrics() -> Response:
        return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)

    @application.post(
        "/shorten",
        status_code=status.HTTP_201_CREATED,
        response_model=ShortenResponse,
    )
    async def create_short_url(
        payload: ShortenRequest,
        request: Request,
    ) -> ShortenResponse:
        return await shorten_url(
            pool=request.app.state.db_pool,
            settings=request.app.state.settings,
            original_url=payload.url,
            ttl_seconds=payload.ttl_seconds,
        )

    @application.get("/stats/{code}", response_model=StatsResponse)
    async def url_stats(code: str, request: Request) -> StatsResponse:
        stats = await get_url_stats(pool=request.app.state.db_pool, code=code)
        if stats is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Short URL not found",
            )
        return stats

    @application.get("/{code}")
    async def redirect_to_url(code: str, request: Request) -> RedirectResponse:
        target = await resolve_url_and_record_click(
            pool=request.app.state.db_pool,
            redis_client=request.app.state.redis_client,
            settings=request.app.state.settings,
            code=code,
            referrer=request.headers.get("referer"),
            user_agent=request.headers.get("user-agent"),
        )
        if target is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Short URL not found",
            )
        return RedirectResponse(url=target, status_code=status.HTTP_302_FOUND)

    return application


app = create_app()
