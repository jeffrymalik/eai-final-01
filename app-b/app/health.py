"""Pemeriksaan kesiapan komponen B.

Monitor berjalan di background dan memeriksa DB, RabbitMQ, dan Kafka secara berkala.
Broker yang lambat start ditangani dengan retry berjeda: API tetap hidup (/health/live),
tetapi /health/ready = 503 sampai semua komponen siap. Jadi container tidak pernah
melaporkan "sehat" hanya karena prosesnya berjalan.
"""

import asyncio
import logging
import sqlite3
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Awaitable, Callable

import aio_pika
import grpc
from aiokafka.admin import AIOKafkaAdminClient

from .config import Settings

log = logging.getLogger("app_b.health")

CHECK_INTERVAL_S = 5
PROBE_TIMEOUT_S = 3


@dataclass
class ComponentStatus:
    ok: bool = False
    detail: str = "belum diperiksa"
    checked_at: str | None = None


@dataclass
class HealthState:
    components: dict[str, ComponentStatus] = field(
        default_factory=lambda: {
            "database": ComponentStatus(),
            "rabbitmq": ComponentStatus(),
            "kafka": ComponentStatus(),
            "grpc": ComponentStatus(),
            "worker": ComponentStatus(),
            "outbox_dispatcher": ComponentStatus(),
        }
    )

    @property
    def ready(self) -> bool:
        return all(c.ok for c in self.components.values())

    def as_dict(self) -> dict:
        return {
            "ready": self.ready,
            "components": {
                name: {"ok": c.ok, "detail": c.detail, "checked_at": c.checked_at}
                for name, c in self.components.items()
            },
        }


def _now() -> str:
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")


def _probe_db_sync(db_path: str) -> str:
    with sqlite3.connect(db_path, timeout=PROBE_TIMEOUT_S) as conn:
        conn.execute("SELECT 1").fetchone()
    return "sqlite ok"


async def probe_db(settings: Settings) -> str:
    return await asyncio.to_thread(_probe_db_sync, settings.db_path)


async def probe_rabbitmq(settings: Settings) -> str:
    conn = await aio_pika.connect(settings.rabbitmq_url, timeout=PROBE_TIMEOUT_S)
    try:
        server = conn.transport.connection.server_properties  # type: ignore[union-attr]
        version = server.get("version", b"?")
        version = version.decode() if isinstance(version, bytes) else str(version)
        return f"terhubung (RabbitMQ {version})"
    finally:
        await conn.close()


async def probe_kafka(settings: Settings) -> str:
    admin = AIOKafkaAdminClient(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        request_timeout_ms=PROBE_TIMEOUT_S * 1000,
    )
    await admin.start()
    try:
        topics = await admin.list_topics()
    finally:
        await admin.close()
    if settings.kafka_topic_status not in topics:
        raise RuntimeError(f"topic {settings.kafka_topic_status} belum ada")
    return f"terhubung, topic {settings.kafka_topic_status} ada"


async def probe_grpc(settings: Settings) -> str:
    async with grpc.aio.insecure_channel(f"localhost:{settings.grpc_port}") as channel:
        await asyncio.wait_for(channel.channel_ready(), timeout=PROBE_TIMEOUT_S)
    return f"listen di port {settings.grpc_port}"


PROBES = {
    "database": probe_db,
    "rabbitmq": probe_rabbitmq,
    "kafka": probe_kafka,
    "grpc": probe_grpc,
}


Probe = Callable[[Settings], Awaitable[str]]


async def run_checks(state: HealthState, settings: Settings, extra: dict[str, Probe] | None = None) -> None:
    for name, probe in {**PROBES, **(extra or {})}.items():
        comp = state.components[name]
        was_ok = comp.ok
        try:
            comp.detail = await asyncio.wait_for(probe(settings), timeout=PROBE_TIMEOUT_S + 2)
            comp.ok = True
        except Exception as exc:  # noqa: BLE001 - status dilaporkan apa adanya
            comp.ok = False
            reason = str(exc) or "tidak merespons"
            comp.detail = f"{type(exc).__name__}: {reason}"[:300]
        comp.checked_at = _now()
        if comp.ok != was_ok:
            log.info("health component=%s ok=%s detail=%s", name, comp.ok, comp.detail)


async def monitor(state: HealthState, settings: Settings, extra: dict[str, Probe] | None = None) -> None:
    while True:
        await run_checks(state, settings, extra)
        await asyncio.sleep(CHECK_INTERVAL_S)
