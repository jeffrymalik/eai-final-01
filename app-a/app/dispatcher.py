"""Dispatcher outbox A -> RabbitMQ command PrepareOrder (contracts/contract-api.md §2 & §5).

Setiap ±1 detik membaca outbox_command berstatus PENDING (urut waktu tulis), publish ke exchange
`kantin.commands` / routing key `order.prepare` dengan PUBLISHER CONFIRM, baru menandai SENT.

- Properti AMQP: message_id = message_id body, content_type JSON, persistent, header x-correlation-id.
- mandatory=True: jika pesan tidak bisa dirutekan ke queue mana pun, publish dianggap gagal.
- Publish gagal (broker mati, tidak ada confirm): attempts+1 dan last_error dicatat, baris tetap
  PENDING, dicoba lagi dengan jeda bertambah (maks 15 s). Pesanan tetap PENDING di UI.
- Crash di antara confirm dan "tandai SENT" bisa membuat command terkirim dua kali dengan
  message_id yang sama; B mendeduplikasi lewat tabel inbox.
"""

import asyncio
import logging
import sqlite3

import aio_pika

from .config import Settings
from .correlation import correlation_scope
from .db import connect, now_iso, transaction

log = logging.getLogger("app_a.dispatcher")

EXCHANGE = "kantin.commands"
ROUTING_KEY = "order.prepare"
QUEUE = "dapur.prepare-order"  # dideklarasikan juga di sini (argumen sama dengan B) agar pesan tidak hilang
POLL_INTERVAL_S = 1.0
BATCH_SIZE = 50
PUBLISH_TIMEOUT_S = 10
MAX_BACKOFF_S = 15


# ---------- akses DB (sinkron, dipanggil lewat to_thread) ----------

def fetch_pending(conn: sqlite3.Connection, limit: int = BATCH_SIZE) -> list[sqlite3.Row]:
    return conn.execute(
        "SELECT rowid, message_id, transaction_id, payload,"
        " json_extract(payload, '$.correlation_id') AS correlation_id"
        " FROM outbox_command WHERE status = 'PENDING' ORDER BY rowid LIMIT ?",
        (limit,),
    ).fetchall()


def mark_sent(conn: sqlite3.Connection, message_id: str) -> None:
    with transaction(conn):
        conn.execute(
            "UPDATE outbox_command SET status = 'SENT', attempts = attempts + 1, sent_at = ?, last_error = NULL"
            " WHERE message_id = ?",
            (now_iso(), message_id),
        )


def mark_attempt_failed(conn: sqlite3.Connection, message_id: str, error: str) -> None:
    with transaction(conn):
        conn.execute(
            "UPDATE outbox_command SET attempts = attempts + 1, last_error = ? WHERE message_id = ?",
            (error[:300], message_id),
        )


def count_pending(conn: sqlite3.Connection) -> int:
    return conn.execute("SELECT COUNT(*) FROM outbox_command WHERE status = 'PENDING'").fetchone()[0]


# ---------- dispatcher ----------

class CommandDispatcher:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.last_error: str | None = None
        self.sent_total = 0
        self._connection: aio_pika.abc.AbstractRobustConnection | None = None
        self._channel: aio_pika.abc.AbstractChannel | None = None
        self._exchange: aio_pika.abc.AbstractExchange | None = None
        self._task: asyncio.Task | None = None

    async def _db(self, fn, *args):
        def call():
            conn = connect(self.settings.db_path)
            try:
                return fn(conn, *args)
            finally:
                conn.close()
        return await asyncio.to_thread(call)

    async def start(self) -> None:
        self._task = asyncio.create_task(self._run(), name="command-dispatcher")

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        if self._connection:
            await self._connection.close()

    @property
    def running(self) -> bool:
        return self._task is not None and not self._task.done()

    @property
    def connected(self) -> bool:
        return self._connection is not None and self._connection.connected.is_set()

    async def health(self) -> tuple[bool, str]:
        if not self.running:
            return False, "task dispatcher berhenti"
        if not self.connected or self._exchange is None:
            return False, f"belum terhubung ke RabbitMQ ({self.last_error or 'menyambung...'})"
        pending = await self._db(count_pending)
        if self.last_error:
            return False, f"publish gagal, {pending} command PENDING: {self.last_error}"
        return True, f"berjalan, terkirim {self.sent_total} sejak start, PENDING {pending}"

    async def _connect(self) -> None:
        delay = 1
        while True:
            try:
                self._connection = await aio_pika.connect_robust(self.settings.rabbitmq_url, timeout=5)
                break
            except Exception as exc:  # noqa: BLE001 - broker belum siap: coba lagi berjeda
                self.last_error = f"connect: {type(exc).__name__}: {exc}"[:200]
                log.warning("RabbitMQ belum bisa dihubungi, coba lagi %ds: %s", delay, self.last_error)
                await asyncio.sleep(delay)
                delay = min(delay * 2, MAX_BACKOFF_S)
        self._channel = await self._connection.channel(publisher_confirms=True, on_return_raises=True)
        self._exchange = await self._channel.declare_exchange(EXCHANGE, aio_pika.ExchangeType.DIRECT, durable=True)
        queue = await self._channel.declare_queue(QUEUE, durable=True)
        await queue.bind(self._exchange, ROUTING_KEY)
        self.last_error = None
        log.info("dispatcher terhubung ke RabbitMQ (publisher confirm), exchange=%s", EXCHANGE)

    async def _run(self) -> None:
        await self._connect()
        backoff = POLL_INTERVAL_S
        while True:
            try:
                ok = await self.dispatch_once()
            except Exception as exc:  # noqa: BLE001 - mis. DB terkunci; jangan matikan loop
                log.exception("dispatch gagal")
                self.last_error = f"{type(exc).__name__}: {exc}"[:200]
                ok = False
            backoff = POLL_INTERVAL_S if ok else min(backoff * 2, MAX_BACKOFF_S)
            await asyncio.sleep(backoff)

    async def publish(self, payload: str, message_id: str, correlation_id: str | None) -> None:
        """Publish satu command dan tunggu confirm broker. Raise jika gagal."""
        assert self._exchange is not None
        msg = aio_pika.Message(
            body=payload.encode(),
            content_type="application/json",
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            message_id=message_id,
            correlation_id=correlation_id,
            type="PrepareOrder",
            headers={"x-correlation-id": correlation_id or ""},
        )
        await asyncio.wait_for(self._exchange.publish(msg, routing_key=ROUTING_KEY, mandatory=True),
                               timeout=PUBLISH_TIMEOUT_S)

    async def dispatch_once(self) -> bool:
        """Kirim semua PENDING yang ada. Return False jika ada publish yang gagal."""
        rows = await self._db(fetch_pending)
        for row in rows:
            with correlation_scope(row["correlation_id"]):
                try:
                    await self.publish(row["payload"], row["message_id"], row["correlation_id"])
                except Exception as exc:  # noqa: BLE001
                    error = f"{type(exc).__name__}: {exc}" if str(exc) else type(exc).__name__
                    self.last_error = error[:200]
                    await self._db(mark_attempt_failed, row["message_id"], error)
                    log.warning("publish message_id=%s GAGAL, tetap PENDING: %s", row["message_id"], error)
                    return False
                await self._db(mark_sent, row["message_id"])
                self.sent_total += 1
                log.info("command PrepareOrder terkirim (confirm) message_id=%s transaction_id=%s, SENT",
                         row["message_id"], row["transaction_id"])
        if rows:
            self.last_error = None
        return True
