"""Event OrderStatusChanged (contracts/messages/order-status-changed.v1.schema.json).

Event TIDAK dikirim langsung ke Kafka. Event ditulis ke tabel outbox_event di transaksi DB
yang sama dengan perubahan status; dispatcher (langkah 5) yang mengirimnya ke Kafka.
"""

import json
import sqlite3
import uuid


def build_status_event(
    *,
    correlation_id: str,
    transaction_id: str,
    aggregate_version: int,
    status: str,
    previous_status: str | None,
    occurred_at: str,
    queue_number: int | None = None,
    reason: str | None = None,
    estimated_ready_at: str | None = None,
) -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "OrderStatusChanged",
        "schema_version": 1,
        "correlation_id": correlation_id,
        "transaction_id": transaction_id,
        "aggregate_version": aggregate_version,
        "occurred_at": occurred_at,
        "data": {
            "status": status,
            "previous_status": previous_status,
            "queue_number": queue_number,
            "reason": reason,
            "estimated_ready_at": estimated_ready_at,
        },
    }


def insert_outbox_event(conn: sqlite3.Connection, event: dict) -> None:
    """Harus dipanggil di dalam transaksi yang sama dengan perubahan kitchen_order."""
    conn.execute(
        "INSERT INTO outbox_event (event_id, transaction_id, aggregate_version, payload, status, created_at)"
        " VALUES (?, ?, ?, ?, 'PENDING', ?)",
        (
            event["event_id"],
            event["transaction_id"],
            event["aggregate_version"],
            json.dumps(event, separators=(",", ":")),
            event["occurred_at"],
        ),
    )
