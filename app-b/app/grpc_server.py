"""gRPC unary kantin.v1.KitchenService/CheckMenuAvailability (contracts/kantin.proto).

Pre-check sesaat untuk Backend A, BUKAN reservasi porsi: worker tetap memvalidasi ulang
stok di dalam transaksi saat memproses command PrepareOrder.

Kode error (sesuai komentar di .proto):
  UNAUTHENTICATED   metadata x-service-token tidak ada / salah
  INVALID_ARGUMENT  items kosong, quantity di luar 1..10, menu_id duplikat
  UNAVAILABLE       database B bermasalah

GRPC_SIMULATED_DELAY_MS (env, default 0) menunda setiap jawaban untuk demo
"deadline terlampaui" di sisi A (deadline A = 2 s). Hanya bisa diubah lewat .env
di server, tidak terbuka untuk pengguna.
"""

import asyncio
import logging
import sqlite3

import grpc

from .auth import check_service_token
from .config import Settings
from .correlation import correlation_scope
from .db import connect, now_iso
from .pb import kantin_pb2, kantin_pb2_grpc

log = logging.getLogger("app_b.grpc")

MAX_QTY = 10


def _metadata(context: grpc.aio.ServicerContext) -> dict[str, str]:
    return {k.lower(): v for k, v in (context.invocation_metadata() or ())}


def _read_menu(db_path: str, menu_ids: list[str]) -> dict[str, sqlite3.Row]:
    conn = connect(db_path)
    try:
        placeholders = ",".join("?" * len(menu_ids))
        rows = conn.execute(
            f"SELECT menu_id, portions_left, is_active FROM menu WHERE menu_id IN ({placeholders})",
            menu_ids,
        ).fetchall()
    finally:
        conn.close()
    return {r["menu_id"]: r for r in rows}


def evaluate_line(menu_id: str, quantity: int, row: sqlite3.Row | None) -> kantin_pb2.LineAvailability:
    """Aturan ketersediaan satu baris. Dipisah agar mudah dites."""
    if row is None:
        return kantin_pb2.LineAvailability(menu_id=menu_id, available=False, portions_left=0,
                                           reason="MENU_NOT_FOUND")
    left = row["portions_left"]
    if not row["is_active"]:
        reason = "MENU_INACTIVE"
    elif left == 0:
        reason = "OUT_OF_STOCK"
    elif left < quantity:
        reason = "INSUFFICIENT_PORTIONS"
    else:
        reason = ""
    return kantin_pb2.LineAvailability(menu_id=menu_id, available=reason == "",
                                       portions_left=left, reason=reason)


class KitchenService(kantin_pb2_grpc.KitchenServiceServicer):
    def __init__(self, settings: Settings, simulated_delay_ms: int = 0):
        self._settings = settings
        self._delay_s = max(simulated_delay_ms, 0) / 1000

    async def CheckMenuAvailability(self, request, context):  # noqa: N802 (nama dari .proto)
        with correlation_scope(request.correlation_id or None):
            if not check_service_token(_metadata(context).get("x-service-token"), self._settings.service_token):
                log.warning("gRPC ditolak: x-service-token tidak ada/salah peer=%s", context.peer())
                await context.abort(grpc.StatusCode.UNAUTHENTICATED, "x-service-token tidak ada atau salah")

            items = list(request.items)
            if not items:
                await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "items minimal 1")
            ids = [i.menu_id for i in items]
            if len(set(ids)) != len(ids):
                await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "menu_id duplikat dalam satu permintaan")
            bad = [i.menu_id for i in items if not 1 <= i.quantity <= MAX_QTY]
            if bad:
                await context.abort(grpc.StatusCode.INVALID_ARGUMENT,
                                    f"quantity harus 1..{MAX_QTY} (menu_id: {', '.join(bad)})")

            if self._delay_s:
                log.info("simulasi lambat %.0f ms", self._delay_s * 1000)
                await asyncio.sleep(self._delay_s)

            try:
                menu = await asyncio.to_thread(_read_menu, self._settings.db_path, ids)
            except sqlite3.Error as exc:
                log.error("gRPC gagal membaca DB: %s", exc)
                await context.abort(grpc.StatusCode.UNAVAILABLE, "database dapur tidak tersedia")

            lines = [evaluate_line(i.menu_id, i.quantity, menu.get(i.menu_id)) for i in items]
            all_ok = all(line.available for line in lines)
            log.info(
                "CheckMenuAvailability all_available=%s items=%s",
                all_ok,
                ",".join(f"{i.menu_id}x{i.quantity}:{line.reason or 'OK'}" for i, line in zip(items, lines)),
            )
            return kantin_pb2.CheckMenuAvailabilityResponse(all_available=all_ok, items=lines, checked_at=now_iso())


async def start_grpc_server(settings: Settings, port: int, simulated_delay_ms: int = 0) -> grpc.aio.Server:
    server = grpc.aio.server()
    kantin_pb2_grpc.add_KitchenServiceServicer_to_server(KitchenService(settings, simulated_delay_ms), server)
    server.add_insecure_port(f"0.0.0.0:{port}")
    await server.start()
    log.info("gRPC server listen port=%d simulated_delay_ms=%d", port, simulated_delay_ms)
    return server
