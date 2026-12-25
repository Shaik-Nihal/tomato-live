import logging
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from app.common.errors import register_exception_handlers
from app.config import Settings, get_settings
from app.db.pool import create_database
from app.db.redis_client import create_redis_manager
from app.modules.auth.router import router as auth_router
from app.modules.dispatch.worker import DispatchWorker
from app.modules.ops.router import router as ops_router
from app.modules.orders.router import router as orders_router
from app.modules.payments.router import router as payments_router
from app.modules.riders.router import router as riders_router
from app.modules.support.router import router as support_router
from app.modules.tracking.router import router as tracking_router

logger = logging.getLogger("tomato.app")


def create_app(settings_override: Settings | None = None) -> FastAPI:
    settings = settings_override or get_settings()

    logging.basicConfig(
        level=getattr(logging, settings.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        db = create_database(settings)
        redis_mgr = create_redis_manager(settings)
        await db.connect()
        await db.migrate()
        await redis_mgr.connect()

        app.state.settings = settings
        app.state.db = db
        app.state.redis = redis_mgr

        worker: DispatchWorker | None = None
        if settings.enable_worker:
            worker = DispatchWorker(db, redis_mgr, settings)
            await worker.start()
            app.state.worker = worker
            app.state.outbox_wake_event = worker.outbox_wake_event
        else:
            app.state.worker = None
            app.state.outbox_wake_event = None

        logger.info(
            "Tomato Live started (env=%s, worker=%s, eval_hooks=%s)",
            settings.app_env,
            settings.enable_worker,
            settings.enable_eval_hooks,
        )
        try:
            yield
        finally:
            if worker is not None:
                await worker.stop()
            await redis_mgr.close()
            await db.close()
            logger.info("Tomato Live shut down cleanly")

    app = FastAPI(
        title="Tomato Live API",
        description=(
            "Order dispatch and live tracking backend: JWT RBAC, strict order state machine "
            "with idempotency, Redis GEO rider tracking with 60s offline detection, "
            "transactional-outbox + Redis Streams async dispatch worker with surge & 2-order "
            "batching, SSE live tracking with ETA, HMAC-signed payment webhooks, and "
            "Groq tool-calling AI support."
        ),
        version="1.0.0",
        docs_url="/docs",
        redoc_url="/redoc",
        openapi_url="/openapi.json",
        lifespan=lifespan,
    )

    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=False,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    @app.middleware("http")
    async def request_context_middleware(request: Request, call_next):
        req_id = request.headers.get("X-Request-Id") or str(uuid.uuid4())
        request.state.request_id = req_id
        response = await call_next(request)
        response.headers["X-Request-Id"] = req_id
        rl_headers = getattr(request.state, "rate_limit_headers", None)
        if rl_headers:
            for k, v in rl_headers.items():
                response.headers[k] = v
        return response

    register_exception_handlers(app)

    @app.get("/", tags=["health"])
    async def root() -> dict[str, object]:
        return {
            "service": "tomato-live",
            "status": "ok",
            "docs": "/docs",
            "health": "/health",
        }

    @app.get("/health", tags=["health"])
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/ready", tags=["health"])
    async def readiness(request: Request) -> JSONResponse:
        db_ok = await request.app.state.db.ping()
        redis_ok = await request.app.state.redis.ping()
        ready = db_ok and redis_ok
        return JSONResponse(
            status_code=200 if ready else 503,
            content={
                "status": "ready" if ready else "degraded",
                "postgres": db_ok,
                "redis": redis_ok,
            },
        )

    app.include_router(auth_router)
    app.include_router(orders_router)
    app.include_router(payments_router)
    app.include_router(riders_router)
    app.include_router(tracking_router)
    app.include_router(support_router)
    app.include_router(ops_router)

    return app


app = create_app()
