"""Penerapan event OrderStatusChanged ke read model A (contracts/contract-api.md §3).

Dipisah dari consumer Kafka supaya aturan dedup dan version guard mudah dites tanpa broker.
Semua langkah untuk satu event berjalan dalam SATU transaksi DB A:

  event_id sudah di processed_events   -> DUPLICATE, tidak ada perubahan
  transaction_id tidak dikenal A       -> UNKNOWN_ORDER, hanya dicatat di processed_events
  aggregate_version <= versi tersimpan -> STALE: baris timeline "diabaikan", status TIDAK ditimpa
  aggregate_version > versi + 1        -> APPLIED_GAP: status terbaru diterapkan, version_gap=1
  selain itu                           -> APPLIED

Versi terlewat ditangani dengan "status terbaru menang": event berikutnya selalu membawa status
lengkap (bukan selisih), jadi read model tetap benar. Jika event yang terlewat datang belakangan,
ia otomatis STALE dan hanya dicatat di timeline.
"""

import json
import logging
import sqlite3
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker

from .db import now_iso, transaction

log = logging.getLogger("app_a.projection")

SCHEMA_FILE = "messages/order-status-changed.v1.schema.json"


class InvalidEvent(Exception):
    pass


def load_validator(contracts_dir: str) -> Draft202012Validator:
    schema = json.loads((Path(contracts_dir) / SCHEMA_FILE).read_text(encoding="utf-8"))
    return Draft202012Validator(schema, format_checker=FormatChecker())


def parse_event(raw: bytes, validator: Draft202012Validator) -> dict:
    try:
        event = json.loads(raw)
    except (ValueError, UnicodeDecodeError) as exc:
        raise InvalidEvent(f"bukan JSON: {exc}") from exc
    if isinstance(event, dict) and event.get("schema_version") != 1:
        raise InvalidEvent(f"schema_version tidak dikenal: {event.get('schema_version')!r}")
    errors = sorted(validator.iter_errors(event), key=lambda e: list(e.path))
    if errors:
        first = errors[0]
        where = "/".join(str(p) for p in first.path) or "(root)"
        raise InvalidEvent(f"{where}: {first.message}"[:300])
    return event


def apply_event(conn: sqlite3.Connection, event: dict) -> str:
    data = event["data"]
    tx = event["transaction_id"]
    version = event["aggregate_version"]
    ts = now_iso()
    with transaction(conn):
        cur = conn.execute("INSERT OR IGNORE INTO processed_events (event_id, processed_at) VALUES (?, ?)",
                           (event["event_id"], ts))
        if cur.rowcount == 0:
            return "DUPLICATE"

        order = conn.execute("SELECT status, aggregate_version FROM orders WHERE transaction_id = ?",
                             (tx,)).fetchone()
        if order is None:
            return "UNKNOWN_ORDER"

        current = order["aggregate_version"]
        if version <= current:
            conn.execute(
                "INSERT INTO order_timeline (transaction_id, status, aggregate_version, event_id, reason,"
                " occurred_at, recorded_at, ignored) VALUES (?, ?, ?, ?, ?, ?, ?, 1)",
                (tx, data["status"], version, event["event_id"], data.get("reason"), event["occurred_at"], ts),
            )
            return "STALE"

        gap = version > current + 1
        conn.execute(
            "UPDATE orders SET status = ?, status_reason = ?, aggregate_version = ?,"
            " queue_number = COALESCE(?, queue_number), estimated_ready_at = ?, updated_at = ?"
            " WHERE transaction_id = ?",
            (data["status"], data.get("reason"), version, data.get("queue_number"),
             data.get("estimated_ready_at"), ts, tx),
        )
        conn.execute(
            "INSERT INTO order_timeline (transaction_id, status, aggregate_version, event_id, reason,"
            " occurred_at, recorded_at, version_gap) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (tx, data["status"], version, event["event_id"], data.get("reason"), event["occurred_at"], ts,
             int(gap)),
        )
        return "APPLIED_GAP" if gap else "APPLIED"
