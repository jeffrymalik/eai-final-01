"""Endpoint operator B (Bearer token, peran OPERATOR).

- Antrean & detail pesanan, ubah status (PREPARING -> READY -> PICKED_UP)
- Ringkasan operasional sederhana
- Kontrol worker PrepareOrder (pause / resume)

Setiap perubahan status oleh operator = satu transaksi DB: kitchen_order (versi +1) +
outbox_event baru (event_id baru). Dispatcher yang mengirim event ke Kafka.
"""

import logging
import sqlite3
from enum import Enum

from fastapi import APIRouter, Depends, Query, Request
from pydantic import BaseModel, Field

from .auth import CurrentUser, require_operator
from .correlation import correlation_scope
from .db import now_iso, transaction
from .deps import get_conn
from .errors import ApiError
from .events import build_status_event, insert_outbox_event

log = logging.getLogger("app_b.operator")

# Transisi yang boleh dilakukan operator (contracts/contract-api.md §4)
TRANSITIONS = {"ACCEPTED": "PREPARING", "PREPARING": "READY", "READY": "PICKED_UP"}
LOW_STOCK_THRESHOLD = 5


class OrderStatus(str, Enum):
    ACCEPTED = "ACCEPTED"
    REJECTED = "REJECTED"
    PREPARING = "PREPARING"
    READY = "READY"
    PICKED_UP = "PICKED_UP"
    FAILED = "FAILED"


class NextStatus(str, Enum):
    PREPARING = "PREPARING"
    READY = "READY"
    PICKED_UP = "PICKED_UP"


class OrderItem(BaseModel):
    menu_id: str
    name: str
    quantity: int


class KitchenOrder(BaseModel):
    transaction_id: str
    correlation_id: str
    queue_number: int | None
    status: OrderStatus
    status_reason: str | None
    aggregate_version: int
    pickup_name: str | None
    total_price: int
    items: list[OrderItem]
    note: str | None
    received_at: str
    updated_at: str


class TimelineEntry(BaseModel):
    event_id: str
    aggregate_version: int
    status: str
    previous_status: str | None
    reason: str | None
    occurred_at: str
    delivery: str = Field(description="PENDING = belum terkirim ke Kafka, SENT = sudah dikonfirmasi broker")
    sent_at: str | None


class KitchenOrderDetail(KitchenOrder):
    timeline: list[TimelineEntry]


class StatusUpdate(BaseModel):
    next_status: NextStatus
    expected_version: int = Field(ge=1, description="Versi yang dilihat operator; jika berbeda -> 409")


class WorkerStatus(str, Enum):
    RUNNING = "RUNNING"
    PAUSED = "PAUSED"


class WorkerState(BaseModel):
    worker: WorkerStatus
    queue_depth: int | None


class LowStockItem(BaseModel):
    menu_id: str
    name: str
    portions_left: int
    is_active: bool


class Summary(BaseModel):
    orders_by_status: dict[str, int]
    low_stock: list[LowStockItem]
    outbox_pending: int
    generated_at: str


router = APIRouter(prefix="/v1/operator", tags=["operator"])

_AUTH = {401: {"description": "Belum login"}, 403: {"description": "Bukan peran operator"}}

_ORDER_COLS = ("transaction_id, correlation_id, queue_number, status, status_reason, aggregate_version,"
               " pickup_name, total_price, note, received_at, updated_at")


# ---------- helper DB ----------

def _items_for(conn: sqlite3.Connection, txids: list[str]) -> dict[str, list[OrderItem]]:
    if not txids:
        return {}
    rows = conn.execute(
        f"SELECT transaction_id, menu_id, name, quantity FROM kitchen_order_item"
        f" WHERE transaction_id IN ({','.join('?' * len(txids))}) ORDER BY menu_id",
        txids,
    ).fetchall()
    out: dict[str, list[OrderItem]] = {t: [] for t in txids}
    for r in rows:
        out[r["transaction_id"]].append(OrderItem(menu_id=r["menu_id"], name=r["name"], quantity=r["quantity"]))
    return out


def _to_order(row: sqlite3.Row, items: list[OrderItem]) -> KitchenOrder:
    return KitchenOrder(**dict(row), items=items)


def _get_order(conn: sqlite3.Connection, txid: str) -> KitchenOrder:
    row = conn.execute(f"SELECT {_ORDER_COLS} FROM kitchen_order WHERE transaction_id = ?", (txid,)).fetchone()
    if row is None:
        raise ApiError(404, "ORDER_NOT_FOUND", f"Pesanan {txid} tidak ditemukan")
    return _to_order(row, _items_for(conn, [txid])[txid])


# ---------- pesanan ----------

@router.get("/orders", response_model=list[KitchenOrder], responses=_AUTH)
def list_orders(
    status: OrderStatus | None = Query(default=None),
    limit: int = Query(default=100, ge=1, le=500),
    _: CurrentUser = Depends(require_operator),
    conn: sqlite3.Connection = Depends(get_conn),
) -> list[KitchenOrder]:
    """Antrean dapur. Pesanan aktif (ACCEPTED/PREPARING/READY) urut nomor antrean, lalu sisanya terbaru dulu."""
    sql = f"SELECT {_ORDER_COLS} FROM kitchen_order"
    params: list = []
    if status is not None:
        sql += " WHERE status = ?"
        params.append(status.value)
    sql += (" ORDER BY CASE WHEN status IN ('ACCEPTED', 'PREPARING', 'READY') THEN 0 ELSE 1 END,"
            " CASE WHEN status IN ('ACCEPTED', 'PREPARING', 'READY') THEN queue_number END,"
            " received_at DESC LIMIT ?")
    params.append(limit)
    rows = conn.execute(sql, params).fetchall()
    items = _items_for(conn, [r["transaction_id"] for r in rows])
    return [_to_order(r, items[r["transaction_id"]]) for r in rows]


@router.get("/orders/{transaction_id}", response_model=KitchenOrderDetail,
            responses={**_AUTH, 404: {"description": "Pesanan tidak ditemukan"}})
def get_order(
    transaction_id: str,
    _: CurrentUser = Depends(require_operator),
    conn: sqlite3.Connection = Depends(get_conn),
) -> KitchenOrderDetail:
    """Detail pesanan + timeline event (dari outbox B, termasuk status kirim ke Kafka)."""
    order = _get_order(conn, transaction_id)
    rows = conn.execute(
        "SELECT event_id, aggregate_version, status AS delivery, sent_at,"
        " json_extract(payload, '$.data.status') AS status,"
        " json_extract(payload, '$.data.previous_status') AS previous_status,"
        " json_extract(payload, '$.data.reason') AS reason,"
        " json_extract(payload, '$.occurred_at') AS occurred_at"
        " FROM outbox_event WHERE transaction_id = ? ORDER BY aggregate_version",
        (transaction_id,),
    ).fetchall()
    return KitchenOrderDetail(**order.model_dump(), timeline=[TimelineEntry(**dict(r)) for r in rows])


@router.post(
    "/orders/{transaction_id}/status",
    response_model=KitchenOrder,
    responses={**_AUTH, 404: {"description": "Pesanan tidak ditemukan"},
               409: {"description": "Transisi status tidak valid atau expected_version tidak cocok"}},
)
def update_status(
    transaction_id: str,
    body: StatusUpdate,
    user: CurrentUser = Depends(require_operator),
    conn: sqlite3.Connection = Depends(get_conn),
) -> KitchenOrder:
    with transaction(conn):
        row = conn.execute(
            "SELECT correlation_id, status, aggregate_version, queue_number FROM kitchen_order"
            " WHERE transaction_id = ?",
            (transaction_id,),
        ).fetchone()
        if row is None:
            raise ApiError(404, "ORDER_NOT_FOUND", f"Pesanan {transaction_id} tidak ditemukan")

        cid = row["correlation_id"]
        with correlation_scope(cid):
            if row["aggregate_version"] != body.expected_version:
                raise ApiError(409, "VERSION_CONFLICT",
                               f"Pesanan sudah berubah (versi sekarang {row['aggregate_version']}, "
                               f"yang dilihat {body.expected_version}). Muat ulang lalu coba lagi.", cid)
            current = row["status"]
            if TRANSITIONS.get(current) != body.next_status.value:
                raise ApiError(409, "INVALID_TRANSITION",
                               f"Tidak bisa mengubah {current} -> {body.next_status.value}", cid)

            ts = now_iso()
            version = row["aggregate_version"] + 1
            conn.execute(
                "UPDATE kitchen_order SET status = ?, aggregate_version = ?, updated_at = ?"
                " WHERE transaction_id = ?",
                (body.next_status.value, version, ts, transaction_id),
            )
            insert_outbox_event(conn, build_status_event(
                correlation_id=cid, transaction_id=transaction_id, aggregate_version=version,
                status=body.next_status.value, previous_status=current, occurred_at=ts,
                queue_number=row["queue_number"],
            ))
            log.info("operator=%s transaction_id=%s %s -> %s v%d -> outbox",
                     user.username, transaction_id, current, body.next_status.value, version)
    return _get_order(conn, transaction_id)


# ---------- ringkasan ----------

@router.get("/summary", response_model=Summary, responses=_AUTH)
def get_summary(
    _: CurrentUser = Depends(require_operator),
    conn: sqlite3.Connection = Depends(get_conn),
) -> Summary:
    counts = {s.value: 0 for s in OrderStatus}
    for r in conn.execute("SELECT status, COUNT(*) AS n FROM kitchen_order GROUP BY status"):
        counts[r["status"]] = r["n"]
    low = conn.execute(
        "SELECT menu_id, name, portions_left, is_active FROM menu WHERE portions_left <= ?"
        " ORDER BY portions_left, menu_id",
        (LOW_STOCK_THRESHOLD,),
    ).fetchall()
    pending = conn.execute("SELECT COUNT(*) FROM outbox_event WHERE status = 'PENDING'").fetchone()[0]
    return Summary(
        orders_by_status=counts,
        low_stock=[LowStockItem(**{**dict(r), "is_active": bool(r["is_active"])}) for r in low],
        outbox_pending=pending,
        generated_at=now_iso(),
    )


# ---------- worker ----------

async def _worker_state(request: Request) -> WorkerState:
    worker = request.app.state.worker
    return WorkerState(worker=WorkerStatus(worker.desired_state), queue_depth=await worker.queue_depth())


@router.get("/worker", response_model=WorkerState, responses=_AUTH)
async def get_worker(request: Request, _: CurrentUser = Depends(require_operator)) -> WorkerState:
    return await _worker_state(request)


@router.post("/worker/pause", response_model=WorkerState, responses=_AUTH)
async def pause_worker(request: Request, user: CurrentUser = Depends(require_operator)) -> WorkerState:
    log.info("operator=%s pause worker", user.username)
    await request.app.state.worker.pause()
    return await _worker_state(request)


@router.post("/worker/resume", response_model=WorkerState, responses=_AUTH)
async def resume_worker(request: Request, user: CurrentUser = Depends(require_operator)) -> WorkerState:
    log.info("operator=%s resume worker", user.username)
    await request.app.state.worker.resume()
    return await _worker_state(request)
