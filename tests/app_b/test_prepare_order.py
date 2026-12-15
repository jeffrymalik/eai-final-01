"""Unit test logika worker PrepareOrder (contracts/contract-api.md §2), tanpa broker."""

import json

import pytest

from app.db import connect
from app.prepare_order import (
    MAX_ATTEMPTS,
    InvalidCommand,
    SimulatedTransientError,
    identify,
    load_validator,
    mark_failed,
    parse_command,
    process_command,
    record_failed_attempt,
    reset_attempts_if_requeued,
)


def portions(conn, menu_id):
    return conn.execute("SELECT portions_left FROM menu WHERE menu_id = ?", (menu_id,)).fetchone()[0]


def outbox(conn, txid):
    return [json.loads(r[0]) for r in conn.execute(
        "SELECT payload FROM outbox_event WHERE transaction_id = ? ORDER BY aggregate_version", (txid,))]


# ---------- aturan bisnis ----------

def test_accepted_mengurangi_porsi_dan_menulis_inbox_outbox_sekaligus(conn, command, event_validator):
    before = portions(conn, "MN-001")
    cmd = command(items=[("MN-001", 2), ("MN-014", 1)])

    outcome = process_command(conn, cmd)

    assert outcome.kind == "ACCEPTED" and outcome.queue_number == 1
    assert portions(conn, "MN-001") == before - 2
    order = conn.execute("SELECT status, aggregate_version FROM kitchen_order WHERE transaction_id = ?",
                         (cmd["transaction_id"],)).fetchone()
    assert tuple(order) == ("ACCEPTED", 1)
    assert conn.execute("SELECT status FROM inbox WHERE message_id = ?", (cmd["message_id"],)).fetchone()[0] == "PROCESSED"
    events = outbox(conn, cmd["transaction_id"])
    assert len(events) == 1
    assert events[0]["data"]["status"] == "ACCEPTED" and events[0]["data"]["previous_status"] is None
    assert events[0]["correlation_id"] == cmd["correlation_id"]
    assert not list(event_validator.iter_errors(events[0])), "event harus sesuai schema kontrak"


def test_pesan_duplikat_tidak_menggandakan_efek_bisnis(conn, command):
    before = portions(conn, "MN-001")
    cmd = command(items=[("MN-001", 3)])

    first = process_command(conn, cmd)
    second = process_command(conn, cmd)  # message_id sama, mis. redelivery setelah crash

    assert first.kind == "ACCEPTED"
    assert second.kind == "DUPLICATE"
    assert portions(conn, "MN-001") == before - 3
    assert len(outbox(conn, cmd["transaction_id"])) == 1


def test_message_id_berbeda_untuk_transaksi_yang_sama_diabaikan(conn, command):
    cmd = command(items=[("MN-001", 1)])
    process_command(conn, cmd)
    before = portions(conn, "MN-001")

    again = dict(cmd, message_id="11111111-1111-4111-8111-111111111111")
    assert process_command(conn, again).kind == "ORDER_EXISTS"
    assert portions(conn, "MN-001") == before


@pytest.mark.parametrize("items, reason", [
    ([("MN-009", 5)], "INSUFFICIENT_PORTIONS"),    # sisa 3
    ([("MN-010", 1)], "INSUFFICIENT_PORTIONS"),    # sisa 0
    ([("MN-011", 1)], "MENU_INACTIVE"),
    ([("MN-999", 1)], "MENU_NOT_FOUND"),
    ([("MN-001", 1), ("MN-009", 4)], "INSUFFICIENT_PORTIONS"),  # satu item gagal -> semua ditolak
])
def test_rejected_tanpa_retry_dan_porsi_tidak_berubah(conn, command, items, reason):
    before = {m: portions(conn, m) for m, _ in items if m != "MN-999"}
    cmd = command(items=items)

    outcome = process_command(conn, cmd)

    assert (outcome.kind, outcome.reason) == ("REJECTED", reason)
    assert {m: portions(conn, m) for m in before} == before
    events = outbox(conn, cmd["transaction_id"])
    assert [(e["data"]["status"], e["data"]["reason"]) for e in events] == [("REJECTED", reason)]


def test_error_sementara_rollback_total(conn, command):
    before = portions(conn, "MN-001")
    cmd = command(items=[("MN-001", 1)])

    with pytest.raises(SimulatedTransientError):
        process_command(conn, cmd, simulate_transient_error=True)

    assert portions(conn, "MN-001") == before
    assert conn.execute("SELECT COUNT(*) FROM kitchen_order").fetchone()[0] == 0
    assert conn.execute("SELECT COUNT(*) FROM outbox_event").fetchone()[0] == 0


# ---------- retry & queue gagal ----------

def test_attempts_tersimpan_di_db_sehingga_restart_tidak_mereset(db_path, command):
    cmd = command()
    counts = []
    for _ in range(MAX_ATTEMPTS):
        c = connect(db_path)  # koneksi baru tiap kali = meniru restart proses
        counts.append(record_failed_attempt(c, cmd["message_id"], "database is locked"))
        c.close()
    assert counts == [1, 2, 3]
    assert counts[-1] >= MAX_ATTEMPTS  # -> worker memindah ke queue gagal


def test_retry_habis_menulis_event_failed_sekali(conn, command, event_validator):
    cmd = command()
    ident = identify(json.dumps(cmd).encode())

    assert mark_failed(conn, ident, "RETRY_EXHAUSTED", "database is locked", cmd) is True
    assert mark_failed(conn, ident, "RETRY_EXHAUSTED", "lagi", cmd) is False  # tidak menimpa

    events = outbox(conn, cmd["transaction_id"])
    assert [(e["aggregate_version"], e["data"]["status"], e["data"]["reason"]) for e in events] == \
        [(1, "FAILED", "RETRY_EXHAUSTED")]
    assert not list(event_validator.iter_errors(events[0]))


def test_pemulihan_manual_dari_failed_melanjutkan_versi(conn, command):
    cmd = command(items=[("MN-002", 1)])
    record_failed_attempt(conn, cmd["message_id"], "x")
    mark_failed(conn, identify(json.dumps(cmd).encode()), "RETRY_EXHAUSTED", "x", cmd)

    assert reset_attempts_if_requeued(conn, cmd["message_id"]) is True
    outcome = process_command(conn, cmd)

    assert outcome.kind == "ACCEPTED"
    events = outbox(conn, cmd["transaction_id"])
    assert [(e["aggregate_version"], e["data"]["previous_status"], e["data"]["status"]) for e in events] == \
        [(1, None, "FAILED"), (2, "FAILED", "ACCEPTED")]


# ---------- validasi kontrak command ----------

@pytest.fixture(scope="module")
def validator():
    import os
    return load_validator(os.environ["CONTRACTS_DIR"])


def test_command_valid_diterima_parser(validator, command):
    cmd = command()
    assert parse_command(json.dumps(cmd).encode(), validator) == cmd


@pytest.mark.parametrize("mutate, expected", [
    (lambda c: c.update(schema_version=99), "schema_version"),
    (lambda c: c["data"]["items"][0].update(quantity=11), "quantity"),
    (lambda c: c.update(occurred_at="2026-12-09T13:10:02"), "occurred_at"),  # tanpa zona waktu
    (lambda c: c.pop("correlation_id"), "correlation_id"),
    (lambda c: c["data"]["items"].append(dict(c["data"]["items"][0])), "duplikat"),
])
def test_command_invalid_ditolak(validator, command, mutate, expected):
    cmd = command()
    mutate(cmd)
    with pytest.raises(InvalidCommand, match=expected):
        parse_command(json.dumps(cmd).encode(), validator)


def test_bukan_json_ditolak(validator):
    with pytest.raises(InvalidCommand, match="bukan JSON"):
        parse_command(b"{rusak", validator)


def test_contoh_di_schema_kontrak_valid(command_validator, validator):
    """Contoh resmi di file schema harus lolos parser B (kontrak A <-> B konsisten)."""
    for example in command_validator.schema["examples"]:
        parse_command(json.dumps(example).encode(), validator)
