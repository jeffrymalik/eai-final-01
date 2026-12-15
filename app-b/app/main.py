"""Aplikasi B — Dapur Kantin.

Langkah 0 (pilot): kerangka FastAPI + health check yang memeriksa DB, RabbitMQ, dan Kafka.
Endpoint bisnis (menu, operator, worker) menyusul di langkah berikutnya.
"""

import asyncio
import contextlib
import logging
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import JSONResponse

from .config import load_settings
from .health import HealthState, monitor

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
log = logging.getLogger("app_b")


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = load_settings()
    Path(settings.db_path).parent.mkdir(parents=True, exist_ok=True)

    app.state.settings = settings
    app.state.health = HealthState()
    monitor_task = asyncio.create_task(monitor(app.state.health, settings), name="health-monitor")
    log.info("app-b start db=%s kafka=%s", settings.db_path, settings.kafka_bootstrap_servers)
    try:
        yield
    finally:
        monitor_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await monitor_task
        log.info("app-b stop")


app = FastAPI(
    title="Dapur Kantin API (Aplikasi B)",
    version="0.1.0",
    lifespan=lifespan,
)


@app.get("/health/live", tags=["health"])
async def health_live() -> dict:
    """Proses hidup. Tidak memeriksa dependensi."""
    return {"status": "alive"}


@app.get("/health/ready", tags=["health"])
async def health_ready() -> JSONResponse:
    """Siap melayani hanya jika DB, RabbitMQ, dan Kafka terhubung."""
    state: HealthState = app.state.health
    return JSONResponse(state.as_dict(), status_code=200 if state.ready else 503)
