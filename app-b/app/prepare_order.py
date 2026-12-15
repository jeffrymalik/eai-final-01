"""Logika bisnis command PrepareOrder (contracts/contract-api.md §2 "Aturan worker B").

Semua fungsi di sini sinkron dan hanya menyentuh SQLite, tanpa RabbitMQ, supaya
mudah dites. Worker (worker.py) yang memanggilnya dan mengurus ACK/publish.
"""

import json
import sqlite3
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker

from .db import now_iso, transaction
from .events import build_status_event, insert_outbox_event

MAX_ATTEMPTS = 3
PREP_MINUTES = 15  # perkiraan waktu masak untuk estimated_ready_at


class InvalidCommand(Exception):
    """Command tidak sesuai kontrak. Tidak di-retry, langsung ke queue gagal."""


class SimulatedTransientError(sqlite3.OperationalError):
    """Dipakai untuk demo 'retry habis' (WORKER_SIMULATE_TRANSIENT_ERROR=1)."""


# ---------- validasi ----------

def load_validator(contracts_dir: str) -> Draft202012Validator:
    schema_path = Path(contracts_dir) / "messages" / "prepare-order.v1.schema.json"
    schema = json.loads(schema_path.read_text(encoding="utf-8"))
    return Draft202012Validator(schema, format_checker=FormatChecker())


def parse_command(body: bytes, validator: Draft202012Validator) -> dict:
    """JSON + JSON Schema + aturan yang tidak bisa diekspresikan di schema."""
    try:
        cmd = json.loads(body)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise InvalidCommand(f"bukan JSON valid: {exc}") from exc

    errors = sorted(validator.iter_errors(cmd), key=lambda e: list(e.absolute_path))
    if errors:
        e = errors[0]
        where = "/".join(str(p) for p in e.absolute_path) or "(root)"
        raise InvalidCommand(f"{where}: {e.message}"[:300])

    ids = [i["menu_id"] for i in cmd["data"]["items"]]
    if len(set(ids)) != len(ids):
        raise InvalidCommand("data/items: menu_id duplikat")
    return cmd


def _is_uuid(value: object) -> bool:
    try:
        uuid.UUID(str(value))
        return True
    except ValueError:
        return False


def identify(body: bytes) -> dict:
    """Ambil message_id / transaction_id / correlation_id seadanya dari pesan (valid atau tidak)."""
    try:
        raw = json.loads(body)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return {}
    if not isinstance(raw, dict):
        return {}
    return {k: raw[k] for k in ("message_id", "transaction_id", "correlation_id") if _is_uuid(raw.get(k))}


# ---------- hasil pemrosesan ----------

@dataclass(frozen=True)
class Outcome:
    kind: str  # ACCEPTED | REJECTED | DUPLICATE | ORDER_EXISTS
    transaction_id: str
    queue_number: int | None = None
    reason: str | None = None


def inbox_status(conn: sqlite3.Connection, message_id: str) -> sqlite3.Row | None:
    return conn.execute("SELECT status, attempts FROM inbox WHERE message_id = ?", (message_id,)).fetchone()


def _check_items(conn: sqlite3.Connection, items: list[dict]) -> tuple[dict[str, sqlite3.Row], str | None]:
    """Return (menu per id, alasan tolak pertama atau None)."""
    ids = [i["menu_id"] for i in items]
    rows = conn.execute(
        f"SELECT menu_id, name, portions_left, is_active FROM menu WHERE menu_id IN ({','.join('?' * len(ids))})",
        ids,
    ).fetchall()
    menu = {r["menu_id"]: r for r in rows}
    for item in items:
        row = menu.get(item["menu_id"])
        if row is None:
            return menu, "MENU_NOT_FOUND"
        if not row["is_active"]:
            return menu, "MENU_INACTIVE"
        if row["portions_left"] < item["quantity"]:
            return menu, "INSUFFICIENT_PORTIONS"
    return menu, None


def _upsert_inbox(conn: sqlite3.Connection, message_id: str, status: str, ts: str, error: str | None = None) -> None:
    conn.execute(
        "INSERT INTO inbox (message_id, status, attempts, last_error, first_seen_at, processed_at)"
        " VALUES (?, ?, 0, ?, ?, ?)"
        " ON CONFLICT (message_id) DO UPDATE SET status = excluded.status,"
        "   last_error = COALESCE(excluded.last_error, inbox.last_error), processed_at = excluded.processed_at",
        (message_id, status, error, ts, ts),
    )


def process_command(conn: sqlite3.Connection, cmd: dict, simulate_transient_error: bool = False) -> Outcome:
    """Langkah 2-3 aturan worker: dedup inbox + aturan bisnis + inbox + outbox dalam SATU transaksi."""
    message_id = cmd["message_id"]
    txid = cmd["transaction_id"]
    data = cmd["data"]

    with transaction(conn):
        seen = inbox_status(conn, message_id)
        if seen is not None and seen["status"] == "PROCESSED":
            return Outcome("DUPLICATE", txid)

        if simulate_transient_error:
            raise SimulatedTransientError("simulasi: database is locked")

        ts = now_iso()
        existing = conn.execute(
            "SELECT status, aggregate_version FROM kitchen_order WHERE transaction_id = ?", (txid,)
        ).fetchone()
        if existing is not None and existing["status"] != "FAILED":
            # message_id berbeda untuk transaksi yang sudah diproses: jangan buat efek bisnis kedua
            _upsert_inbox(conn, message_id, "PROCESSED", ts)
            return Outcome("ORDER_EXISTS", txid)

        menu, reason = _check_items(conn, data["items"])
        if reason is None:
            for item in data["items"]:
                conn.execute(
                    "UPDATE menu SET portions_left = portions_left - ?, updated_at = ? WHERE menu_id = ?",
                    (item["quantity"], ts, item["menu_id"]),
                )
            queue_number = conn.execute("SELECT COALESCE(MAX(queue_number), 0) + 1 FROM kitchen_order").fetchone()[0]
            status = "ACCEPTED"
            estimated = (datetime.fromisoformat(ts) + timedelta(minutes=PREP_MINUTES)).isoformat(timespec="seconds")
        else:
            queue_number, status, estimated = None, "REJECTED", None

        # Pesanan yang pernah FAILED lalu dipulihkan manual: lanjutkan versinya (v+1)
        previous_status = existing["status"] if existing else None
        version = existing["aggregate_version"] + 1 if existing else 1
        _write_order(conn, cmd, status=status, reason=reason, version=version,
                     queue_number=queue_number, ts=ts, menu=menu, replace=existing is not None)
        _upsert_inbox(conn, message_id, "PROCESSED", ts)
        insert_outbox_event(conn, build_status_event(
            correlation_id=cmd["correlation_id"], transaction_id=txid, aggregate_version=version,
            status=status, previous_status=previous_status, occurred_at=ts,
            queue_number=queue_number, reason=reason, estimated_ready_at=estimated,
        ))
    return Outcome(status, txid, queue_number=queue_number, reason=reason)


def _write_order(conn: sqlite3.Connection, cmd: dict | None, *, status: str, reason: str | None, version: int,
                 queue_number: int | None, ts: str, menu: dict[str, sqlite3.Row] | None = None,
                 replace: bool = False, txid: str | None = None, correlation_id: str | None = None) -> None:
    data = (cmd or {}).get("data") or {}
    txid = txid or cmd["transaction_id"]
    correlation_id = correlation_id or cmd["correlation_id"]
    if replace:
        conn.execute(
            "UPDATE kitchen_order SET status = ?, status_reason = ?, aggregate_version = ?, queue_number = ?,"
            " updated_at = ? WHERE transaction_id = ?",
            (status, reason, version, queue_number, ts, txid),
        )
        conn.execute("DELETE FROM kitchen_order_item WHERE transaction_id = ?", (txid,))
    else:
        conn.execute(
            "INSERT INTO kitchen_order (transaction_id, correlation_id, queue_number, status, status_reason,"
            " aggregate_version, customer_ref, pickup_name, total_price, note, received_at, updated_at)"
            " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (txid, correlation_id, queue_number, status, reason, version, data.get("customer_ref"),
             data.get("pickup_name"), data.get("total_price", 0), data.get("note"), ts, ts),
        )
    for item in data.get("items", []):
        row = (menu or {}).get(item["menu_id"])
        conn.execute(
            "INSERT INTO kitchen_order_item (transaction_id, menu_id, name, quantity, unit_price) VALUES (?, ?, ?, ?, ?)",
            (txid, item["menu_id"], row["name"] if row else item["menu_id"], item["quantity"], item["unit_price"]),
        )


# ---------- kegagalan ----------

def record_failed_attempt(conn: sqlite3.Connection, message_id: str, error: str) -> int:
    """Tambah inbox.attempts (persisten, jadi restart tidak mereset anggaran retry). Return attempts baru."""
    ts = now_iso()
    with transaction(conn):
        conn.execute(
            "INSERT INTO inbox (message_id, status, attempts, last_error, first_seen_at) VALUES (?, 'RETRYING', 1, ?, ?)"
            " ON CONFLICT (message_id) DO UPDATE SET status = 'RETRYING', attempts = inbox.attempts + 1,"
            "   last_error = excluded.last_error",
            (message_id, error[:300], ts),
        )
        return conn.execute("SELECT attempts FROM inbox WHERE message_id = ?", (message_id,)).fetchone()[0]


def reset_attempts_if_requeued(conn: sqlite3.Connection, message_id: str) -> bool:
    """Pesan yang sudah di queue gagal lalu dipindah balik operator: mulai anggaran retry dari 0."""
    with transaction(conn):
        cur = conn.execute(
            "UPDATE inbox SET status = 'RETRYING', attempts = 0 WHERE message_id = ? AND status = 'FAILED'",
            (message_id,),
        )
    return cur.rowcount > 0


def mark_failed(conn: sqlite3.Connection, ident: dict, reason: str, error: str, cmd: dict | None = None) -> bool:
    """Catat kegagalan permanen: inbox FAILED, dan jika pesanannya bisa dikenali, kitchen_order FAILED
    + event FAILED ke outbox (agar UI A tidak tertahan di PENDING). Return True jika event ditulis."""
    ts = now_iso()
    txid, cid, mid = ident.get("transaction_id"), ident.get("correlation_id"), ident.get("message_id")
    with transaction(conn):
        if mid:
            _upsert_inbox(conn, mid, "FAILED", ts, error[:300])
        if not (txid and cid):
            return False
        existing = conn.execute(
            "SELECT status, aggregate_version FROM kitchen_order WHERE transaction_id = ?", (txid,)
        ).fetchone()
        if existing is not None:
            return False  # pesanan sudah punya status dari pesan lain; jangan ditimpa
        _write_order(conn, cmd, status="FAILED", reason=reason, version=1, queue_number=None, ts=ts,
                     txid=txid, correlation_id=cid)
        insert_outbox_event(conn, build_status_event(
            correlation_id=cid, transaction_id=txid, aggregate_version=1, status="FAILED",
            previous_status=None, occurred_at=ts, reason=reason,
        ))
    return True
