"""Consumer Kafka A: dedup event_id, version guard, versi terlewat, event invalid, replay terpisah."""

import json

import pytest

from conftest import insert_pending_order, make_event


def _order(conn, tx):
    return conn.execute("SELECT * FROM orders WHERE transaction_id = ?", (tx,)).fetchone()


def _timeline(conn, tx):
    return conn.execute("SELECT * FROM order_timeline WHERE transaction_id = ? ORDER BY id", (tx,)).fetchall()


def test_event_diterapkan_ke_read_model(conn):
    from app.projection import apply_event

    tx = insert_pending_order(conn)
    assert apply_event(conn, make_event(tx, 1, "ACCEPTED", queue_number=7)) == "APPLIED"
    o = _order(conn, tx)
    assert (o["status"], o["aggregate_version"], o["queue_number"]) == ("ACCEPTED", 1, 7)
    assert [t["status"] for t in _timeline(conn, tx)] == ["ACCEPTED"]


def test_event_duplikat_tidak_menggandakan_efek(conn):
    from app.projection import apply_event

    tx = insert_pending_order(conn)
    ev = make_event(tx, 1, "ACCEPTED", queue_number=3)
    assert apply_event(conn, ev) == "APPLIED"
    assert apply_event(conn, ev) == "DUPLICATE"
    assert apply_event(conn, ev) == "DUPLICATE"
    assert len(_timeline(conn, tx)) == 1
    assert conn.execute("SELECT COUNT(*) FROM processed_events").fetchone()[0] == 1


def test_versi_lama_tidak_menimpa_versi_baru(conn):
    from app.projection import apply_event

    tx = insert_pending_order(conn)
    apply_event(conn, make_event(tx, 1, "ACCEPTED", queue_number=1))
    apply_event(conn, make_event(tx, 2, "PREPARING", "ACCEPTED", queue_number=1))
    apply_event(conn, make_event(tx, 3, "READY", "PREPARING", queue_number=1))
    # event v2 datang lagi (event_id beda, mis. publish ulang) -> diabaikan
    assert apply_event(conn, make_event(tx, 2, "PREPARING", "ACCEPTED")) == "STALE"
    o = _order(conn, tx)
    assert (o["status"], o["aggregate_version"]) == ("READY", 3)
    last = _timeline(conn, tx)[-1]
    assert last["ignored"] == 1 and last["status"] == "PREPARING"


def test_versi_terlewat_status_terbaru_menang(conn):
    from app.projection import apply_event

    tx = insert_pending_order(conn)
    apply_event(conn, make_event(tx, 1, "ACCEPTED", queue_number=4))
    assert apply_event(conn, make_event(tx, 3, "READY", "PREPARING")) == "APPLIED_GAP"
    o = _order(conn, tx)
    assert (o["status"], o["aggregate_version"], o["queue_number"]) == ("READY", 3, 4)  # nomor antrean tetap
    assert _timeline(conn, tx)[-1]["version_gap"] == 1
    # v2 yang terlambat datang -> STALE, status tetap READY
    assert apply_event(conn, make_event(tx, 2, "PREPARING", "ACCEPTED")) == "STALE"
    assert _order(conn, tx)["status"] == "READY"


def test_rejected_menyimpan_alasan(conn):
    from app.projection import apply_event

    tx = insert_pending_order(conn)
    apply_event(conn, make_event(tx, 1, "REJECTED", reason="INSUFFICIENT_PORTIONS"))
    o = _order(conn, tx)
    assert (o["status"], o["status_reason"]) == ("REJECTED", "INSUFFICIENT_PORTIONS")


def test_pesanan_tidak_dikenal_hanya_dicatat(conn):
    from app.projection import apply_event

    ev = make_event("00000000-0000-4000-8000-000000000001", 1, "ACCEPTED")
    assert apply_event(conn, ev) == "UNKNOWN_ORDER"
    assert conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0] == 0


def test_event_sesuai_schema_lolos_parse(event_validator):
    from app.projection import parse_event

    ev = make_event("c0a8012e-7f3b-4e21-b8d4-0a1b2c3d4e5f", 1, "ACCEPTED", queue_number=1)
    assert parse_event(json.dumps(ev).encode(), event_validator)["event_id"] == ev["event_id"]


@pytest.mark.parametrize("mutate", [
    lambda e: e.update(schema_version=2),
    lambda e: e.pop("aggregate_version"),
    lambda e: e["data"].update(status="DIMASAK"),
    lambda e: e.update(occurred_at="2026-12-09T13:10:05"),  # tanpa zona waktu
])
def test_event_invalid_ditolak(event_validator, mutate):
    from app.projection import InvalidEvent, parse_event

    ev = make_event("c0a8012e-7f3b-4e21-b8d4-0a1b2c3d4e5f", 1, "ACCEPTED")
    mutate(ev)
    with pytest.raises(InvalidEvent):
        parse_event(json.dumps(ev).encode(), event_validator)


def test_bukan_json_ditolak(event_validator):
    from app.projection import InvalidEvent, parse_event

    with pytest.raises(InvalidEvent):
        parse_event(b"{bukan json", event_validator)


def test_replay_membangun_read_model_terpisah_tanpa_dobel(tmp_path, conn):
    from app.db import connect
    from app.replay import apply_replay, init_replay_db

    path = str(tmp_path / "replay.db")
    init_replay_db(path)
    r = connect(path)
    tx = "c0a8012e-7f3b-4e21-b8d4-0a1b2c3d4e5f"
    e1, e2 = make_event(tx, 1, "ACCEPTED", queue_number=9), make_event(tx, 2, "PREPARING", "ACCEPTED")
    assert apply_replay(r, e1, 0, 10, "g") and apply_replay(r, e2, 0, 11, "g")
    assert not apply_replay(r, e1, 0, 10, "g")  # dibaca lagi -> tidak dobel
    apply_replay(r, make_event(tx, 1, "ACCEPTED"), 0, 12, "g")  # versi lama -> status tidak mundur
    row = r.execute("SELECT status, aggregate_version, queue_number FROM order_status_replay").fetchone()
    assert tuple(row) == ("PREPARING", 2, 9)
    assert r.execute("SELECT COUNT(*) FROM order_timeline_replay").fetchone()[0] == 3
    r.close()
    # database utama tidak tersentuh
    assert conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0] == 0
