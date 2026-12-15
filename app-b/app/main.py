"""Aplikasi B — Dapur Kantin.

Startup: buat skema DB + seed data sintetis (idempoten), lalu jalankan health monitor.
"""

import asyncio
import contextlib
import logging
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import JSONResponse

from . import auth, menu, operator_api
from .config import load_settings
from .correlation import install_correlation_middleware, setup_logging
from .dispatcher import OutboxDispatcher
from .errors import install_error_handlers
from .grpc_server import start_grpc_server
from .health import HealthState, monitor
from .seed import seed
from .worker import PrepareOrderWorker

setup_logging()
log = logging.getLogger("app_b")


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = load_settings()
    Path(settings.db_path).parent.mkdir(parents=True, exist_ok=True)
    await asyncio.to_thread(seed, settings.db_path, settings.operator_username, settings.operator_password)

    app.state.settings = settings
    app.state.health = HealthState()
    grpc_server = await start_grpc_server(settings, settings.grpc_port, settings.grpc_simulated_delay_ms)

    worker = PrepareOrderWorker(settings)
    app.state.worker = worker
    await worker.start()

    dispatcher = OutboxDispatcher(settings)
    app.state.dispatcher = dispatcher
    await dispatcher.start()

    async def probe_worker(_settings) -> str:
        ok, detail = worker.health()
        if not ok:
            raise RuntimeError(detail)
        return detail

    async def probe_dispatcher(_settings) -> str:
        ok, detail = await dispatcher.health()
        if not ok:
            raise RuntimeError(detail)
        return detail

    monitor_task = asyncio.create_task(
        monitor(app.state.health, settings, {"worker": probe_worker, "outbox_dispatcher": probe_dispatcher}),
        name="health-monitor")
    log.info("app-b start db=%s kafka=%s simulate_transient_error=%s", settings.db_path,
             settings.kafka_bootstrap_servers, settings.worker_simulate_transient_error)
    try:
        yield
    finally:
        await worker.stop()
        await dispatcher.stop()
        await grpc_server.stop(grace=3)
        monitor_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await monitor_task
        log.info("app-b stop")


app = FastAPI(
    title="Dapur Kantin API (Aplikasi B)",
    version="0.1.0",
    lifespan=lifespan,
)
install_error_handlers(app)
install_correlation_middleware(app)
app.include_router(auth.router)
app.include_router(menu.router)
app.include_router(operator_api.router)


@app.get("/health/live", tags=["health"])
async def health_live() -> dict:
    """Proses hidup. Tidak memeriksa dependensi."""
    return {"status": "alive"}


@app.get("/health/ready", tags=["health"])
async def health_ready() -> JSONResponse:
    """Siap melayani hanya jika DB, RabbitMQ, dan Kafka terhubung."""
    state: HealthState = app.state.health
    return JSONResponse(state.as_dict(), status_code=200 if state.ready else 503)
