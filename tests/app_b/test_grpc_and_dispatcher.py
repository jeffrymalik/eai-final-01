"""Unit test aturan gRPC CheckMenuAvailability dan dispatcher outbox (tanpa broker)."""

import asyncio
import json
from types import SimpleNamespace

import pytest

from app.auth import check_service_token, hash_password, verify_password
from app.db import connect
from app.dispatcher import OutboxDispatcher
from app.grpc_server import evaluate_line
from app.prepare_order import process_command


# ---------- gRPC ----------

def menu_row(portions_left, is_active=1):
    return {"portions_left": portions_left, "is_active": is_active}


@pytest.mark.parametrize("row, qty, available, reason", [
    (menu_row(10), 2, True, ""),
    (menu_row(2), 2, True, ""),             # pas habis tetap tersedia
    (menu_row(2), 3, False, "INSUFFICIENT_PORTIONS"),
    (menu_row(0), 1, False, "OUT_OF_STOCK"),
    (menu_row(10, is_active=0), 1, False, "MENU_INACTIVE"),
    (None, 1, False, "MENU_NOT_FOUND"),
])
def test_evaluate_line(row, qty, available, reason):
    line = evaluate_line("MN-X", qty, row)
    assert (line.available, line.reason) == (available, reason)


def test_token_layanan_dan_password():
    assert check_service_token("abc", "abc")
    assert not check_service_token("abd", "abc")
    assert not check_service_token(None, "abc")
    assert not check_service_token("", "abc")
    stored = hash_password("dapur123")
    assert stored.startswith("scrypt$") and "dapur123" not in stored
    assert verify_password("dapur123", stored)
    assert not verify_password("salah", stored)


# ---------- dispatcher outbox ----------

class FakeProducer:
    """Meniru AIOKafkaProducer.send_and_wait; bisa diatur gagal setelah n kiriman."""

    def __init__(self, fail_after=None):
        self.sent = []
        self.fail_after = fail_after

    async def send_and_wait(self, topic, key, value, headers):
        if self.fail_after is not None and len(self.sent) >= self.fail_after:
            raise ConnectionError("broker tidak tersedia")
        self.sent.append((topic, key.decode(), json.loads(value)))
        return SimpleNamespace(partition=0, offset=len(self.sent) - 1)


def _seed_events(db_path, command, n):
    c = connect(db_path)
    txids = []
    for _ in range(n):
        cmd = command(items=[("MN-013", 1)])
        process_command(c, cmd)
        txids.append(cmd["transaction_id"])
    c.close()
    return txids


def _statuses(db_path):
    c = connect(db_path)
    rows = c.execute("SELECT status, attempts, last_error FROM outbox_event ORDER BY rowid").fetchall()
    c.close()
    return [tuple(r) for r in rows]


def _dispatcher(db_path, producer):
    settings = SimpleNamespace(db_path=db_path, kafka_topic_status="order.status.changed")
    d = OutboxDispatcher(settings)
    d.producer = producer
    return d


def test_dispatcher_kirim_berurutan_key_transaction_id_lalu_sent(db_path, command):
    txids = _seed_events(db_path, command, 3)
    producer = FakeProducer()

    assert asyncio.run(_dispatcher(db_path, producer).dispatch_once()) is True

    assert [key for _, key, _ in producer.sent] == txids
    assert all(event["transaction_id"] == key for _, key, event in producer.sent)
    assert [s for s, _, _ in _statuses(db_path)] == ["SENT"] * 3


def test_dispatcher_gagal_tetap_pending_dan_berhenti_agar_urutan_terjaga(db_path, command):
    _seed_events(db_path, command, 3)
    producer = FakeProducer(fail_after=1)

    assert asyncio.run(_dispatcher(db_path, producer).dispatch_once()) is False

    rows = _statuses(db_path)
    assert rows[0][0] == "SENT"
    assert rows[1][0] == "PENDING" and rows[1][1] == 1 and "broker tidak tersedia" in rows[1][2]
    assert rows[2] == ("PENDING", 0, None), "event berikutnya tidak boleh dicoba (menyalip)"

    # broker pulih -> sisa terkirim
    producer.fail_after = None
    assert asyncio.run(_dispatcher(db_path, producer).dispatch_once()) is True
    assert [s for s, _, _ in _statuses(db_path)] == ["SENT"] * 3
