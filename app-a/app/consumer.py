"""Consumer Kafka A: topic order.status.changed, group `pemesanan-a` (contracts/contract-api.md §3).

- enable_auto_commit=False. Offset di-commit SETELAH transaksi DB A berhasil (projection.apply_event).
- Gagal menyimpan (mis. DB terkunci): offset TIDAK di-commit, consumer mundur (seek) ke pesan yang
  sama dan mencoba lagi dengan jeda. Tidak ada event yang dilewati diam-diam.
- Event rusak / schema_version tidak dikenal: dicatat di log lalu dilewati (offset di-commit) agar
  tidak menyumbat partition; status pesanan tidak diubah.
- At-least-once + dedup event_id. Tidak diklaim exactly-once lintas DB dan broker.
"""

import asyncio
import logging

from aiokafka import AIOKafkaConsumer, TopicPartition

from .config import Settings
from .correlation import correlation_scope
from .db import connect
from .projection import InvalidEvent, apply_event, load_validator, parse_event

log = logging.getLogger("app_a.consumer")

MAX_BACKOFF_S = 15


class StatusEventConsumer:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.validator = load_validator(settings.contracts_dir)
        self.consumer: AIOKafkaConsumer | None = None
        self.last_error: str | None = None
        self.applied_total = 0
        self.last_event_at: str | None = None
        self._task: asyncio.Task | None = None

    async def start(self) -> None:
        self._task = asyncio.create_task(self._run(), name="kafka-status-consumer")

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        if self.consumer:
            await self.consumer.stop()

    @property
    def running(self) -> bool:
        return self._task is not None and not self._task.done()

    def health(self) -> tuple[bool, str]:
        if not self.running:
            return False, "task consumer berhenti"
        if self.consumer is None:
            return False, f"belum terhubung ke Kafka ({self.last_error or 'menyambung...'})"
        if self.last_error:
            return False, f"gagal menerapkan event: {self.last_error}"
        return True, (f"group {self.settings.kafka_group_id}, diterapkan {self.applied_total} event sejak start")

    async def _start_consumer(self) -> None:
        delay = 1
        while True:
            consumer = AIOKafkaConsumer(
                self.settings.kafka_topic_status,
                bootstrap_servers=self.settings.kafka_bootstrap_servers,
                group_id=self.settings.kafka_group_id,
                enable_auto_commit=False,
                auto_offset_reset="earliest",
            )
            try:
                await consumer.start()
                self.consumer = consumer
                self.last_error = None
                log.info("consumer Kafka terhubung topic=%s group=%s (auto-commit OFF)",
                         self.settings.kafka_topic_status, self.settings.kafka_group_id)
                return
            except Exception as exc:  # noqa: BLE001 - Kafka belum siap: coba lagi berjeda
                await consumer.stop()
                self.last_error = f"{type(exc).__name__}: {exc}"[:200]
                log.warning("Kafka belum bisa dihubungi, coba lagi %ds: %s", delay, self.last_error)
                await asyncio.sleep(delay)
                delay = min(delay * 2, MAX_BACKOFF_S)

    def _apply_sync(self, event: dict) -> str:
        conn = connect(self.settings.db_path)
        try:
            return apply_event(conn, event)
        finally:
            conn.close()

    async def _run(self) -> None:
        await self._start_consumer()
        assert self.consumer is not None
        backoff = 1
        while True:
            msg = await self.consumer.getone()
            tp = TopicPartition(msg.topic, msg.partition)
            try:
                event = parse_event(msg.value, self.validator)
            except InvalidEvent as exc:
                log.error("event dilewati partition=%s offset=%s: %s", msg.partition, msg.offset, exc)
                await self.consumer.commit({tp: msg.offset + 1})
                continue

            with correlation_scope(event["correlation_id"]):
                try:
                    outcome = await asyncio.to_thread(self._apply_sync, event)
                except Exception as exc:  # noqa: BLE001 - jangan commit; ulangi pesan yang sama
                    self.last_error = f"{type(exc).__name__}: {exc}"[:200]
                    log.exception("gagal menyimpan event_id=%s, offset tidak di-commit, ulang dalam %ds",
                                  event["event_id"], backoff)
                    self.consumer.seek(tp, msg.offset)
                    await asyncio.sleep(backoff)
                    backoff = min(backoff * 2, MAX_BACKOFF_S)
                    continue

                await self.consumer.commit({tp: msg.offset + 1})
                backoff = 1
                self.last_error = None
                self.last_event_at = event["occurred_at"]
                if outcome.startswith("APPLIED"):
                    self.applied_total += 1
                log.info("event_id=%s transaction_id=%s v%s %s -> %s, offset %s di-commit",
                         event["event_id"], event["transaction_id"], event["aggregate_version"],
                         event["data"]["status"], outcome, msg.offset)
