"""REST A untuk UI A: menu (proxy ke B), buat pesanan, daftar & detail pesanan.

POST /v1/orders (contracts/openapi-a-pemesanan.yaml):
  1. Validasi input (400)
  2. gRPC CheckMenuAvailability ke B, deadline 2 s (409/503/504; pesanan TIDAK disimpan jika gagal)
  3. Ambil harga dari REST menu B (harga dikunci saat pesan)
  4. Simpan order PENDING + timeline + outbox_command PrepareOrder dalam SATU transaksi DB
  5. Balas 202; dispatcher yang mengirim command ke RabbitMQ
"""

import json
import logging
import sqlite3
import uuid
from typing import Literal

from fastapi import APIRouter, Depends, Header, Path, Query, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, field_validator

from .auth import CurrentUser, require_student
from .correlation import get_correlation_id
from .db import now_iso, transaction
from .deps import get_conn
from .errors import ApiError

log = logging.getLogger("app_a.orders")

router = APIRouter(prefix="/v1", tags=["pemesanan"])

UUID_PATTERN = r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"


# ---------- model ----------

class OrderLineIn(BaseModel):
    menu_id: str = Field(min_length=1, max_length=20)
    quantity: int = Field(ge=1, le=10)


class CreateOrderRequest(BaseModel):
    items: list[OrderLineIn] = Field(min_length=1, max_length=10)
    note: str | None = Field(default=None, max_length=200)

    @field_validator("items")
    @classmethod
    def _unique_menu(cls, items: list[OrderLineIn]) -> list[OrderLineIn]:
        ids = [i.menu_id for i in items]
        if len(set(ids)) != len(ids):
            raise ValueError("menu_id tidak boleh duplikat, gabungkan jumlahnya")
        return items

    @field_validator("note")
    @classmethod
    def _strip_note(cls, note: str | None) -> str | None:
        note = (note or "").strip()
        return note or None


class CreateOrderResponse(BaseModel):
    transaction_id: str
    correlation_id: str
    status: Literal["PENDING"] = "PENDING"


# ---------- menu ----------

@router.get("/menu", responses={502: {"description": "B membalas error / data tidak valid"},
                                504: {"description": "B timeout / tidak tersedia"}})
def get_menu(
    request: Request,
    category: Literal["MAKANAN", "MINUMAN", "CEMILAN"] | None = Query(default=None),
    _user: CurrentUser = Depends(require_student),
) -> dict:
    items = request.app.state.kitchen.fetch_menu(category=category, active_only=True)
    return {"items": items, "fetched_at": now_iso(), "source": "app-b REST /v1/menu"}


# ---------- buat pesanan ----------

def build_prepare_order(*, message_id: str, correlation_id: str, transaction_id: str, occurred_at: str,
                        user: CurrentUser, lines: list[dict], total: int, note: str | None) -> dict:
    """Command PrepareOrder sesuai contracts/messages/prepare-order.v1.schema.json."""
    return {
        "message_id": message_id,
        "message_type": "PrepareOrder",
        "schema_version": 1,
        "correlation_id": correlation_id,
        "transaction_id": transaction_id,
        "occurred_at": occurred_at,
        "data": {
            "customer_ref": user.customer_ref,
            "pickup_name": user.display_name[:50],
            "items": [{"menu_id": l["menu_id"], "quantity": l["quantity"], "unit_price": l["unit_price"]}
                      for l in lines],
            "total_price": total,
            "note": note,
        },
    }


def _existing_by_key(conn: sqlite3.Connection, username: str, key: str) -> sqlite3.Row | None:
    return conn.execute(
        "SELECT transaction_id, correlation_id FROM orders WHERE username = ? AND idempotency_key = ?",
        (username, key),
    ).fetchone()


@router.post(
    "/orders",
    status_code=202,
    response_model=CreateOrderResponse,
    responses={400: {"description": "Input tidak valid"}, 401: {"description": "Belum login"},
               409: {"description": "Pre-check gRPC: menu habis"}, 503: {"description": "gRPC UNAVAILABLE"},
               504: {"description": "gRPC DEADLINE_EXCEEDED"}},
)
def create_order(
    body: CreateOrderRequest,
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key", max_length=100),
    user: CurrentUser = Depends(require_student),
    conn: sqlite3.Connection = Depends(get_conn),
):
    key = (idempotency_key or "").strip() or None
    if key:
        found = _existing_by_key(conn, user.username, key)
        if found:
            log.info("Idempotency-Key sama, kembalikan pesanan yang ada transaction_id=%s", found["transaction_id"])
            return CreateOrderResponse(transaction_id=found["transaction_id"],
                                       correlation_id=found["correlation_id"])

    correlation_id = get_correlation_id() or str(uuid.uuid4())
    kitchen = request.app.state.kitchen
    lines_in = [(i.menu_id, i.quantity) for i in body.items]

    # 2. Pre-check gRPC (bukan reservasi; B memvalidasi ulang saat memproses command)
    check = kitchen.check_availability(correlation_id, lines_in)
    if not check.all_available:
        bad = [i for i in check.items if not i["available"]]
        log.info("pre-check menolak: %s", ",".join(f"{i['menu_id']}:{i['reason']}" for i in bad))
        raise ApiError(409, "MENU_UNAVAILABLE", "Sebagian menu tidak tersedia", details={"items": bad})

    # 3. Harga dan nama dari katalog B (REST, timeout 3 s)
    menu = {m["menu_id"]: m for m in kitchen.fetch_menu(active_only=False)}
    missing = [m for m, _ in lines_in if m not in menu]
    if missing:
        raise ApiError(409, "MENU_UNAVAILABLE", "Menu tidak ditemukan di katalog dapur",
                       details={"items": [{"menu_id": m, "available": False, "reason": "MENU_NOT_FOUND"}
                                          for m in missing]})
    lines = [{"menu_id": m, "name": menu[m]["name"], "quantity": q, "unit_price": menu[m]["price"]}
             for m, q in lines_in]
    total = sum(l["quantity"] * l["unit_price"] for l in lines)

    # 4. Order PENDING + outbox dalam satu transaksi
    transaction_id = str(uuid.uuid4())
    message_id = str(uuid.uuid4())
    ts = now_iso()
    command = build_prepare_order(message_id=message_id, correlation_id=correlation_id,
                                  transaction_id=transaction_id, occurred_at=ts, user=user,
                                  lines=lines, total=total, note=body.note)
    try:
        with transaction(conn):
            conn.execute(
                "INSERT INTO orders (transaction_id, correlation_id, username, status, aggregate_version,"
                " total_price, note, idempotency_key, created_at, updated_at)"
                " VALUES (?, ?, ?, 'PENDING', 0, ?, ?, ?, ?, ?)",
                (transaction_id, correlation_id, user.username, total, body.note, key, ts, ts),
            )
            conn.executemany(
                "INSERT INTO order_item (transaction_id, menu_id, name, quantity, unit_price) VALUES (?, ?, ?, ?, ?)",
                [(transaction_id, l["menu_id"], l["name"], l["quantity"], l["unit_price"]) for l in lines],
            )
            conn.execute(
                "INSERT INTO order_timeline (transaction_id, status, aggregate_version, occurred_at, recorded_at)"
                " VALUES (?, 'PENDING', 0, ?, ?)",
                (transaction_id, ts, ts),
            )
            conn.execute(
                "INSERT INTO outbox_command (message_id, transaction_id, payload, status, created_at)"
                " VALUES (?, ?, ?, 'PENDING', ?)",
                (message_id, transaction_id, json.dumps(command, separators=(",", ":")), ts),
            )
    except sqlite3.IntegrityError:
        # Dua klik bersamaan dengan Idempotency-Key sama: yang kalah mengembalikan pesanan pemenang
        found = _existing_by_key(conn, user.username, key) if key else None
        if not found:
            raise
        return CreateOrderResponse(transaction_id=found["transaction_id"], correlation_id=found["correlation_id"])

    log.info("pesanan PENDING transaction_id=%s message_id=%s total=%d -> outbox", transaction_id, message_id, total)
    return JSONResponse(
        CreateOrderResponse(transaction_id=transaction_id, correlation_id=correlation_id).model_dump(),
        status_code=202, headers={"Location": f"/v1/orders/{transaction_id}"},
    )


# ---------- baca pesanan ----------

def _order_dict(conn: sqlite3.Connection, row: sqlite3.Row, with_timeline: bool) -> dict:
    tx = row["transaction_id"]
    items = conn.execute(
        "SELECT menu_id, name, quantity, unit_price FROM order_item WHERE transaction_id = ? ORDER BY rowid",
        (tx,),
    ).fetchall()
    order = {
        "transaction_id": tx,
        "correlation_id": row["correlation_id"],
        "status": row["status"],
        "status_reason": row["status_reason"],
        "queue_number": row["queue_number"],
        "estimated_ready_at": row["estimated_ready_at"],
        "aggregate_version": row["aggregate_version"],
        "total_price": row["total_price"],
        "note": row["note"],
        "items": [dict(i) for i in items],
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
    }
    if with_timeline:
        order["timeline"] = [
            {"status": t["status"], "at": t["occurred_at"], "recorded_at": t["recorded_at"],
             "event_id": t["event_id"], "aggregate_version": t["aggregate_version"], "reason": t["reason"],
             "ignored": bool(t["ignored"]), "version_gap": bool(t["version_gap"])}
            for t in conn.execute("SELECT * FROM order_timeline WHERE transaction_id = ? ORDER BY id", (tx,))
        ]
        out = conn.execute(
            "SELECT message_id, status, attempts, last_error, sent_at FROM outbox_command WHERE transaction_id = ?",
            (tx,),
        ).fetchone()
        order["dispatch"] = dict(out) if out else None
    return order


@router.get("/orders")
def list_orders(
    user: CurrentUser = Depends(require_student),
    conn: sqlite3.Connection = Depends(get_conn),
) -> list[dict]:
    rows = conn.execute(
        "SELECT * FROM orders WHERE username = ? ORDER BY created_at DESC, rowid DESC LIMIT 100", (user.username,)
    ).fetchall()
    return [_order_dict(conn, r, with_timeline=False) for r in rows]


@router.get("/orders/{transaction_id}", responses={404: {"description": "Tidak ditemukan / bukan milik pengguna"}})
def get_order(
    transaction_id: str = Path(pattern=UUID_PATTERN),
    user: CurrentUser = Depends(require_student),
    conn: sqlite3.Connection = Depends(get_conn),
) -> dict:
    row = conn.execute(
        "SELECT * FROM orders WHERE transaction_id = ? AND username = ?", (transaction_id.lower(), user.username)
    ).fetchone()
    if row is None:
        # 404 juga untuk pesanan milik orang lain: tidak membocorkan keberadaannya
        raise ApiError(404, "NOT_FOUND", "Pesanan tidak ditemukan")
    return _order_dict(conn, row, with_timeline=True)
