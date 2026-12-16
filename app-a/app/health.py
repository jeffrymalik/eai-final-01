"""Pemeriksaan kesiapan komponen A.

/health/ready = 200 hanya jika database, RabbitMQ, Kafka, dispatcher outbox, dan consumer Kafka
siap. Jadi container tidak dilaporkan sehat hanya karena prosesnya berjalan, dan worker yang mati
diam-diam terlihat.

Ketersediaan B (REST & gRPC) dilaporkan sebagai INFORMASI saja, tidak memengaruhi `ready`:
A harus tetap hidup ketika B mati supaya UI A bisa menampilkan error yang jujur.
"""

import asyncio
import logging
import sqlite3
import urllib.request
from dataclasses import dataclass, field
from typing import Awaitable, Callable

import aio_pika
import grpc
from aiokafka.admin import AIOKafkaAdminClient

from .config import Settings
from .db import now_iso

log = logging.getLogger("app_a.health")

CHECK_INTERVAL_S = 5
PROBE_TIMEOUT_S = 3

Probe = Callable[[Settings], Awaitable[str]]


@dataclass
class ComponentStatus:
    ok: bool = False
    detail: str = "belum diperiksa"
    checked_at: str | None = None


@dataclass
class HealthState:
    components: dict[str, ComponentStatus] = field(default_factory=lambda: {
        "database": ComponentStatus(),
        "rabbitmq": ComponentStatus(),
        "kafka": ComponentStatus(),
        "outbox_dispatcher": ComponentStatus(),
        "kafka_consumer": ComponentStatus(),
    })
    info: dict[str, ComponentStatus] = field(default_factory=lambda: {
        "app_b_rest": ComponentStatus(),
        "app_b_grpc": ComponentStatus(),
    })

    @property
    def ready(self) -> bool:
        return all(c.ok for c in self.components.values())

    def as_dict(self) -> dict:
        def dump(items: dict[str, ComponentStatus]) -> dict:
            return {n: {"ok": c.ok, "detail": c.detail, "checked_at": c.checked_at} for n, c in items.items()}
        return {"ready": self.ready, "components": dump(self.components), "dependencies_info": dump(self.info)}


def _probe_db_sync(db_path: str) -> str:
    with sqlite3.connect(db_path, timeout=PROBE_TIMEOUT_S) as conn:
        conn.execute("SELECT 1").fetchone()
    return "sqlite ok"


async def probe_db(settings: Settings) -> str:
    return await asyncio.to_thread(_probe_db_sync, settings.db_path)


async def probe_rabbitmq(settings: Settings) -> str:
    conn = await aio_pika.connect(settings.rabbitmq_url, timeout=PROBE_TIMEOUT_S)
    await conn.close()
    return "terhubung"


async def probe_kafka(settings: Settings) -> str:
    admin = AIOKafkaAdminClient(bootstrap_servers=settings.kafka_bootstrap_servers,
                                request_timeout_ms=PROBE_TIMEOUT_S * 1000)
    await admin.start()
    try:
        topics = await admin.list_topics()
    finally:
        await admin.close()
    if settings.kafka_topic_status not in topics:
        raise RuntimeError(f"topic {settings.kafka_topic_status} belum ada")
    return f"terhubung, topic {settings.kafka_topic_status} ada"


def _probe_b_rest_sync(settings: Settings) -> str:
    with urllib.request.urlopen(f"{settings.b_rest_url}/health/live", timeout=PROBE_TIMEOUT_S) as res:
        return f"HTTP {res.status}"


async def probe_b_rest(settings: Settings) -> str:
    return await asyncio.to_thread(_probe_b_rest_sync, settings)


async def probe_b_grpc(settings: Settings) -> str:
    async with grpc.aio.insecure_channel(settings.b_grpc_target) as channel:
        await asyncio.wait_for(channel.channel_ready(), timeout=PROBE_TIMEOUT_S)
    return f"{settings.b_grpc_target} terhubung"


async def _run(items: dict[str, ComponentStatus], probes: dict[str, Probe], settings: Settings) -> None:
    for name, probe in probes.items():
        comp = items[name]
        was_ok = comp.ok
        try:
            comp.detail = await asyncio.wait_for(probe(settings), timeout=PROBE_TIMEOUT_S + 2)
            comp.ok = True
        except Exception as exc:  # noqa: BLE001 - status dilaporkan apa adanya
            comp.ok = False
            comp.detail = f"{type(exc).__name__}: {str(exc) or 'tidak merespons'}"[:300]
        comp.checked_at = now_iso()
        if comp.ok != was_ok:
            log.info("health component=%s ok=%s detail=%s", name, comp.ok, comp.detail)


async def monitor(state: HealthState, settings: Settings, extra: dict[str, Probe]) -> None:
    core = {"database": probe_db, "rabbitmq": probe_rabbitmq, "kafka": probe_kafka, **extra}
    info = {"app_b_rest": probe_b_rest, "app_b_grpc": probe_b_grpc}
    while True:
        await _run(state.components, core, settings)
        await _run(state.info, info, settings)
        await asyncio.sleep(CHECK_INTERVAL_S)
