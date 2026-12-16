"""Dispatcher outbox A: publish gagal -> tetap PENDING (attempts dicatat); confirm -> SENT."""

import asyncio
import json

from conftest import insert_pending_order


def _add_outbox(conn, tx, message_id):
    from app.db import now_iso

    payload = json.dumps({"message_id": message_id, "correlation_id": "cid", "transaction_id": tx})
    conn.execute("INSERT INTO outbox_command (message_id, transaction_id, payload, status, created_at)"
                 " VALUES (?, ?, ?, 'PENDING', ?)", (message_id, tx, payload, now_iso()))


class FakeDispatcher:
    """CommandDispatcher dengan publish diganti (tanpa RabbitMQ)."""

    def __new__(cls, settings, fail: bool):
        from app.dispatcher import CommandDispatcher

        d = CommandDispatcher(settings)
        d.published = []

        async def publish(payload, message_id, correlation_id):
            if fail:
                raise ConnectionError("broker tidak tersedia")
            d.published.append(message_id)

        d.publish = publish
        return d


def test_publish_gagal_tetap_pending(settings, conn):
    tx = insert_pending_order(conn)
    _add_outbox(conn, tx, "m-1")
    d = FakeDispatcher(settings, fail=True)
    assert asyncio.run(d.dispatch_once()) is False
    row = conn.execute("SELECT status, attempts, last_error FROM outbox_command").fetchone()
    assert row["status"] == "PENDING" and row["attempts"] == 1 and "broker" in row["last_error"]
    # pesanan tetap PENDING, tidak ada sukses palsu
    assert conn.execute("SELECT status FROM orders").fetchone()[0] == "PENDING"


def test_publish_confirm_ditandai_sent_berurutan(settings, conn):
    tx1, tx2 = insert_pending_order(conn), insert_pending_order(conn)
    _add_outbox(conn, tx1, "m-1")
    _add_outbox(conn, tx2, "m-2")
    d = FakeDispatcher(settings, fail=False)
    assert asyncio.run(d.dispatch_once()) is True
    assert d.published == ["m-1", "m-2"]
    rows = conn.execute("SELECT status, sent_at FROM outbox_command").fetchall()
    assert all(r["status"] == "SENT" and r["sent_at"] for r in rows)
    # putaran berikutnya tidak mengirim ulang
    assert asyncio.run(d.dispatch_once()) is True and d.published == ["m-1", "m-2"]
