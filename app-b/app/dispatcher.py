"""Dispatcher outbox B -> Kafka topic order.status.changed (contracts/contract-api.md §3 & §5).

Setiap ±1 detik membaca outbox_event berstatus PENDING (urut sesuai waktu tulis), publish ke
Kafka, MENUNGGU konfirmasi broker (acks=all), baru menandai SENT.

- Key pesan = transaction_id -> semua event satu pesanan masuk partition yang sama (urutan terjaga).
- Producer idempoten (enable_idempotence=True).
- Jika publish gagal: attempts+1 dan last_error dicatat, baris tetap PENDING, batch berhenti
  (supaya event versi berikutnya tidak menyalip), lalu dicoba lagi dengan jeda bertambah.
- Crash di antara "broker konfirmasi" dan "tandai SENT" bisa membuat event terkirim dua kali.
  Itu aman karena A mendeduplikasi berdasarkan event_id. Tidak diklaim exactly-once.
"""

import asyncio
import logging
import sqlite3

from aiokafka import AIOKafkaProducer

from .config import Settings
from .correlation import correlation_scope
from .db import connect, now_iso, transaction

log = logging.getLogger("app_b.dispatcher")

POLL_INTERVAL_S = 1.0
BATCH_SIZE = 50
SEND_TIMEOUT_S = 15
MAX_BACKOFF_S = 15


# ---------- akses DB (sinkron, dipanggil lewat to_thread) ----------

def fetch_pending(conn: sqlite3.Connection, limit: int = BATCH_SIZE) -> list[sqlite3.Row]:
    return conn.execute(
        "SELECT rowid, event_id, transaction_id, aggregate_version, payload,"
        " json_extract(payload, '$.correlation_id') AS correlation_id,"
        " json_extract(payload, '$.data.status') AS status"
        " FROM outbox_event WHERE status = 'PENDING' ORDER BY rowid LIMIT ?",
        (limit,),
    ).fetchall()


def mark_sent(conn: sqlite3.Connection, event_id: str) -> None:
    with transaction(conn):
        conn.execute(
            "UPDATE outbox_event SET status = 'SENT', attempts = attempts + 1, sent_at = ?, last_error = NULL"
            " WHERE event_id = ?",
            (now_iso(), event_id),
        )


def mark_attempt_failed(conn: sqlite3.Connection, event_id: str, error: str) -> None:
    with transaction(conn):
        conn.execute(
            "UPDATE outbox_event SET attempts = attempts + 1, last_error = ? WHERE event_id = ?",
            (error[:300], event_id),
        )


def count_pending(conn: sqlite3.Connection) -> int:
    return conn.execute("SELECT COUNT(*) FROM outbox_event WHERE status = 'PENDING'").fetchone()[0]


# ---------- dispatcher ----------

class OutboxDispatcher:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.producer: AIOKafkaProducer | None = None
        self.last_error: str | None = None
        self.sent_total = 0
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
        self._task = asyncio.create_task(self._run(), name="outbox-dispatcher")

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        if self.producer:
            await self.producer.stop()

    @property
    def running(self) -> bool:
        return self._task is not None and not self._task.done()

    async def health(self) -> tuple[bool, str]:
        if not self.running:
            return False, "task dispatcher berhenti"
        if self.producer is None:
            return False, f"producer Kafka belum terhubung ({self.last_error or 'menyambung...'})"
        pending = await self._db(count_pending)
        if self.last_error:
            return False, f"publish gagal, {pending} event PENDING: {self.last_error}"
        return True, f"berjalan, terkirim {self.sent_total} sejak start, PENDING {pending}"

    async def _start_producer(self) -> None:
        delay = 1
        while True:
            producer = AIOKafkaProducer(
                bootstrap_servers=self.settings.kafka_bootstrap_servers,
                acks="all",
                enable_idempotence=True,
                request_timeout_ms=10_000,
            )
            try:
                await producer.start()
                self.producer = producer
                self.last_error = None
                log.info("producer Kafka terhubung (acks=all, idempotent)")
                return
            except Exception as exc:  # noqa: BLE001 - Kafka belum siap: coba lagi berjeda
                await producer.stop()
                self.last_error = f"{type(exc).__name__}: {exc}"[:200]
                log.warning("Kafka belum bisa dihubungi, coba lagi %ds: %s", delay, self.last_error)
                await asyncio.sleep(delay)
                delay = min(delay * 2, MAX_BACKOFF_S)

    async def _run(self) -> None:
        await self._start_producer()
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

    async def dispatch_once(self) -> bool:
        """Kirim semua PENDING yang ada. Return False jika ada publish yang gagal."""
        assert self.producer is not None
        rows = await self._db(fetch_pending)
        for row in rows:
            with correlation_scope(row["correlation_id"]):
                try:
                    meta = await asyncio.wait_for(
                        self.producer.send_and_wait(
                            self.settings.kafka_topic_status,
                            key=row["transaction_id"].encode(),
                            value=row["payload"].encode(),
                            headers=[
                                ("event_type", b"OrderStatusChanged"),
                                ("x-correlation-id", (row["correlation_id"] or "").encode()),
                            ],
                        ),
                        timeout=SEND_TIMEOUT_S,
                    )
                except Exception as exc:  # noqa: BLE001
                    error = f"{type(exc).__name__}: {exc}" if str(exc) else type(exc).__name__
                    self.last_error = error[:200]
                    await self._db(mark_attempt_failed, row["event_id"], error)
                    log.warning("publish event_id=%s GAGAL, tetap PENDING: %s", row["event_id"], error)
                    return False  # berhenti agar urutan event per pesanan tetap terjaga

                await self._db(mark_sent, row["event_id"])
                self.sent_total += 1
                log.info(
                    "event terkirim event_id=%s transaction_id=%s v%s %s -> partition=%s offset=%s, SENT",
                    row["event_id"], row["transaction_id"], row["aggregate_version"], row["status"],
                    meta.partition, meta.offset,
                )
        if rows:
            self.last_error = None
        return True
