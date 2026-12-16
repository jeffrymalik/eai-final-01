"""Aplikasi A — Pemesanan Kantin.

Satu proses async berisi: API REST (FastAPI), dispatcher outbox -> RabbitMQ, consumer Kafka,
dan health monitor. Jika dispatcher/consumer mati, /health/ready menjadi 503 (tidak diam-diam).
"""

import asyncio
import contextlib
import logging
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from . import auth, orders
from .config import load_settings
from .consumer import StatusEventConsumer
from .correlation import install_correlation_middleware, setup_logging
from .dispatcher import CommandDispatcher
from .errors import install_error_handlers
from .health import HealthState, monitor
from .kitchen_client import KitchenClient
from .seed import seed

setup_logging()
log = logging.getLogger("app_a")


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = load_settings()
    Path(settings.db_path).parent.mkdir(parents=True, exist_ok=True)
    await asyncio.to_thread(seed, settings.db_path, settings.student_username, settings.student_password)

    app.state.settings = settings
    app.state.health = HealthState()
    app.state.kitchen = KitchenClient(settings)

    dispatcher = CommandDispatcher(settings)
    consumer = StatusEventConsumer(settings)
    app.state.dispatcher = dispatcher
    app.state.consumer = consumer
    await dispatcher.start()
    await consumer.start()

    async def probe_dispatcher(_settings) -> str:
        ok, detail = await dispatcher.health()
        if not ok:
            raise RuntimeError(detail)
        return detail

    async def probe_consumer(_settings) -> str:
        ok, detail = consumer.health()
        if not ok:
            raise RuntimeError(detail)
        return detail

    monitor_task = asyncio.create_task(
        monitor(app.state.health, settings,
                {"outbox_dispatcher": probe_dispatcher, "kafka_consumer": probe_consumer}),
        name="health-monitor")
    log.info("app-a start db=%s b_rest=%s b_grpc=%s", settings.db_path, settings.b_rest_url, settings.b_grpc_target)
    try:
        yield
    finally:
        await dispatcher.stop()
        await consumer.stop()
        app.state.kitchen.close()
        monitor_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await monitor_task
        log.info("app-a stop")


app = FastAPI(title="Pemesanan Kantin API (Aplikasi A)", version="1.0.0", lifespan=lifespan)
install_error_handlers(app)
install_correlation_middleware(app)
# UI A memakai proxy nginx (origin sama). CORS hanya untuk akses langsung dari dev server lokal.
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:3000", "http://127.0.0.1:3000"],
    allow_methods=["GET", "POST"],
    allow_headers=["Authorization", "Content-Type", "Idempotency-Key", "X-Correlation-Id"],
    expose_headers=["X-Correlation-Id"],
)
app.include_router(auth.router)
app.include_router(orders.router)


@app.get("/health/live", tags=["health"])
async def health_live() -> dict:
    """Proses hidup. Tidak memeriksa dependensi."""
    return {"status": "alive"}


@app.get("/health/ready", tags=["health"])
async def health_ready() -> JSONResponse:
    """Siap hanya jika DB, RabbitMQ, Kafka, dispatcher, dan consumer siap. Status B hanya informasi."""
    state: HealthState = app.state.health
    return JSONResponse(state.as_dict(), status_code=200 if state.ready else 503)
