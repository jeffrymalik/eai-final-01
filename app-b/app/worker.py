"""Worker RabbitMQ: konsumsi command PrepareOrder (contracts/contract-api.md §2).

Alur per pesan (manual ACK, prefetch 1):
  invalid            -> publish ke .failed (x-fail-reason=INVALID_COMMAND, tunggu confirm)
                        -> catat FAILED di DB -> ACK
  duplikat           -> ACK saja (inbox PROCESSED)
  sukses             -> 1 transaksi DB (porsi, kitchen_order, inbox, outbox_event) -> COMMIT -> ACK
  error sementara    -> inbox.attempts + 1 (di DB)
                        attempts < 3  -> publish ke .retry (TTL 10 s, kembali ke queue utama) -> ACK
                        attempts >= 3 -> publish ke .failed (RETRY_EXHAUSTED) -> event FAILED -> ACK

Koneksi memakai connect_robust: jika RabbitMQ putus, aio-pika menyambung ulang dan
memulihkan consumer sendiri. Pause = consumer dibatalkan (API B tetap hidup), status
PAUSED disimpan di DB sehingga bertahan saat restart.
"""

import asyncio
import logging
from typing import Any, Callable

import aio_pika
from aio_pika.abc import AbstractIncomingMessage

from .config import Settings
from .correlation import correlation_scope
from .db import connect, get_setting, set_setting
from .prepare_order import (
    MAX_ATTEMPTS,
    InvalidCommand,
    identify,
    load_validator,
    mark_failed,
    parse_command,
    process_command,
    record_failed_attempt,
    reset_attempts_if_requeued,
)

log = logging.getLogger("app_b.worker")

EXCHANGE = "kantin.commands"
ROUTING_KEY = "order.prepare"
QUEUE = "dapur.prepare-order"
RETRY_QUEUE = "dapur.prepare-order.retry"
FAILED_QUEUE = "dapur.prepare-order.failed"
RETRY_TTL_MS = 10_000

STATE_KEY = "worker.prepare_order.state"
# Header yang diatur broker; tidak disalin saat publish ulang.
_BROKER_HEADERS = {"x-death", "x-first-death-exchange", "x-first-death-queue", "x-first-death-reason",
                   "x-last-death-exchange", "x-last-death-queue", "x-last-death-reason"}


class PrepareOrderWorker:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.validator = load_validator(settings.contracts_dir)
        self.desired_state = "RUNNING"
        self.last_error: str | None = None
        self._connection: aio_pika.abc.AbstractRobustConnection | None = None
        self._channel: aio_pika.abc.AbstractChannel | None = None
        self._queue: aio_pika.abc.AbstractQueue | None = None
        self._consumer_tag: str | None = None
        self._lock = asyncio.Lock()
        self._task: asyncio.Task | None = None

    # ---------- siklus hidup ----------

    async def start(self) -> None:
        self.desired_state = await asyncio.to_thread(get_setting, self.settings.db_path, STATE_KEY, "RUNNING")
        self._task = asyncio.create_task(self._connect_loop(), name="prepare-order-worker")

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
        if self._connection:
            await self._connection.close()

    async def _connect_loop(self) -> None:
        delay = 1
        while True:
            try:
                self._connection = await aio_pika.connect_robust(self.settings.rabbitmq_url, timeout=5)
                break
            except Exception as exc:  # noqa: BLE001 - broker belum siap: coba lagi berjeda
                self.last_error = f"connect: {type(exc).__name__}: {exc}"[:200]
                log.warning("RabbitMQ belum bisa dihubungi, coba lagi %ds: %s", delay, self.last_error)
                await asyncio.sleep(delay)
                delay = min(delay * 2, 15)

        self._channel = await self._connection.channel(publisher_confirms=True, on_return_raises=True)
        await self._channel.set_qos(prefetch_count=1)
        self._queue = await self._declare_topology(self._channel)
        self.last_error = None
        log.info("worker terhubung ke RabbitMQ, state=%s", self.desired_state)
        async with self._lock:
            if self.desired_state == "RUNNING":
                await self._consume()

    @staticmethod
    async def _declare_topology(ch: aio_pika.abc.AbstractChannel) -> aio_pika.abc.AbstractQueue:
        exchange = await ch.declare_exchange(EXCHANGE, aio_pika.ExchangeType.DIRECT, durable=True)
        queue = await ch.declare_queue(QUEUE, durable=True)
        await queue.bind(exchange, ROUTING_KEY)
        await ch.declare_queue(RETRY_QUEUE, durable=True, arguments={
            "x-message-ttl": RETRY_TTL_MS,
            "x-dead-letter-exchange": EXCHANGE,
            "x-dead-letter-routing-key": ROUTING_KEY,
        })
        await ch.declare_queue(FAILED_QUEUE, durable=True)
        return queue

    async def _consume(self) -> None:
        assert self._queue is not None
        self._consumer_tag = await self._queue.consume(self._on_message, no_ack=False)
        log.info("worker mulai konsumsi queue=%s", QUEUE)

    # ---------- pause / resume / status ----------

    async def pause(self) -> None:
        async with self._lock:
            await asyncio.to_thread(set_setting, self.settings.db_path, STATE_KEY, "PAUSED")
            self.desired_state = "PAUSED"
            if self._queue is not None and self._consumer_tag is not None:
                await self._queue.cancel(self._consumer_tag)
                self._consumer_tag = None
            log.info("worker PAUSED oleh operator (pesan baru menunggu di queue)")

    async def resume(self) -> None:
        async with self._lock:
            await asyncio.to_thread(set_setting, self.settings.db_path, STATE_KEY, "RUNNING")
            self.desired_state = "RUNNING"
            if self._queue is not None and self._consumer_tag is None:
                await self._consume()
            log.info("worker RUNNING lagi")

    @property
    def connected(self) -> bool:
        return self._connection is not None and self._connection.connected.is_set()

    @property
    def consuming(self) -> bool:
        return self.connected and self._consumer_tag is not None

    async def queue_depth(self) -> int | None:
        """Jumlah pesan siap di queue utama (tidak termasuk yang sedang diproses)."""
        if not self.connected or self._queue is None:
            return None
        try:
            result = await asyncio.wait_for(self._queue.declare(), timeout=3)
            return result.message_count
        except Exception:  # noqa: BLE001
            return None

    def health(self) -> tuple[bool, str]:
        if not self.connected:
            return False, f"tidak terhubung ke RabbitMQ ({self.last_error or 'menyambung...'})"
        if self.desired_state == "PAUSED":
            return True, "PAUSED oleh operator (disengaja), command menunggu di queue"
        if not self.consuming:
            return False, "seharusnya RUNNING tetapi tidak sedang konsumsi"
        return True, f"RUNNING, konsumsi {QUEUE}"

    # ---------- pemrosesan pesan ----------

    async def _db(self, fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        def call() -> Any:
            conn = connect(self.settings.db_path)
            try:
                return fn(conn, *args, **kwargs)
            finally:
                conn.close()
        return await asyncio.to_thread(call)

    async def _publish_copy(self, queue_name: str, src: AbstractIncomingMessage, extra: dict[str, Any]) -> None:
        """Publish salinan pesan ke queue lain dan TUNGGU confirm broker (dipanggil sebelum ACK asal)."""
        assert self._channel is not None
        headers = {k: v for k, v in (src.headers or {}).items() if k not in _BROKER_HEADERS}
        headers.update(extra)
        msg = aio_pika.Message(
            body=src.body,
            content_type="application/json",
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            message_id=src.message_id,
            correlation_id=src.correlation_id,
            headers=headers,
        )
        await self._channel.default_exchange.publish(msg, routing_key=queue_name, mandatory=True)

    async def _on_message(self, message: AbstractIncomingMessage) -> None:
        ident = identify(message.body)
        cid = ident.get("correlation_id") or (message.headers or {}).get("x-correlation-id")
        with correlation_scope(str(cid) if cid else None):
            try:
                await self._handle(message, ident)
            except Exception:  # noqa: BLE001 - mis. DB mati total: jangan hilangkan pesan
                log.exception("pesan gagal ditangani, dikembalikan ke queue (nack requeue) dalam 2 s")
                await asyncio.sleep(2)
                await message.nack(requeue=True)

    async def _handle(self, message: AbstractIncomingMessage, ident: dict) -> None:
        # 1. Validasi kontrak
        try:
            cmd = parse_command(message.body, self.validator)
        except InvalidCommand as exc:
            detail = str(exc)
            log.warning("command INVALID message_id=%s: %s", ident.get("message_id", "-"), detail)
            await self._publish_copy(FAILED_QUEUE, message, {
                "x-fail-reason": "INVALID_COMMAND", "x-fail-detail": detail[:250]})
            wrote_event = await self._db(mark_failed, ident, "INVALID_COMMAND", detail)
            await message.ack()
            log.info("command dipindah ke %s (INVALID_COMMAND), event FAILED=%s, ACK", FAILED_QUEUE, wrote_event)
            return

        mid = cmd["message_id"]
        if await self._db(reset_attempts_if_requeued, mid):
            log.info("message_id=%s datang lagi dari pemulihan manual queue gagal, attempts direset", mid)

        # 2-3. Dedup + aturan bisnis + inbox + outbox dalam satu transaksi
        try:
            outcome = await self._db(process_command, cmd,
                                     simulate_transient_error=self.settings.worker_simulate_transient_error)
        except Exception as exc:  # noqa: BLE001 - 4. error sementara
            await self._handle_transient(message, cmd, ident, exc)
            return

        if outcome.kind == "DUPLICATE":
            log.info("message_id=%s DUPLIKAT (sudah PROCESSED), ACK tanpa efek bisnis", mid)
        elif outcome.kind == "ORDER_EXISTS":
            log.warning("transaction_id=%s sudah punya pesanan, message_id=%s diabaikan", outcome.transaction_id, mid)
        else:
            log.info("transaction_id=%s %s queue_number=%s reason=%s -> outbox, COMMIT, ACK",
                     outcome.transaction_id, outcome.kind, outcome.queue_number, outcome.reason)
        await message.ack()

    async def _handle_transient(self, message: AbstractIncomingMessage, cmd: dict, ident: dict,
                                exc: Exception) -> None:
        error = f"{type(exc).__name__}: {exc}"
        attempts = await self._db(record_failed_attempt, cmd["message_id"], error)
        if attempts < MAX_ATTEMPTS:
            await self._publish_copy(RETRY_QUEUE, message, {"x-attempts": attempts, "x-last-error": error[:250]})
            await message.ack()
            log.warning("error sementara attempt %d/%d (%s) -> %s, coba lagi dalam %ds",
                        attempts, MAX_ATTEMPTS, error, RETRY_QUEUE, RETRY_TTL_MS // 1000)
            return
        await self._publish_copy(FAILED_QUEUE, message, {
            "x-fail-reason": "RETRY_EXHAUSTED", "x-attempts": attempts, "x-fail-detail": error[:250]})
        wrote_event = await self._db(mark_failed, ident, "RETRY_EXHAUSTED", error, cmd)
        await message.ack()
        log.error("retry habis (%d/%d): %s -> %s, event FAILED=%s, ACK",
                  attempts, MAX_ATTEMPTS, error, FAILED_QUEUE, wrote_event)
