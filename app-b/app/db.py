"""Database SQLite milik Aplikasi B (tidak pernah dibaca oleh A).

Skema dibuat idempoten (CREATE ... IF NOT EXISTS) setiap startup.
Tabel reliability (inbox, outbox_event) mengikuti contracts/contract-api.md §5.
"""

import sqlite3
from contextlib import contextmanager
from datetime import datetime
from typing import Iterator

SCHEMA = """
CREATE TABLE IF NOT EXISTS menu (
    menu_id        TEXT PRIMARY KEY,
    name           TEXT    NOT NULL,
    category       TEXT    NOT NULL CHECK (category IN ('MAKANAN', 'MINUMAN', 'CEMILAN')),
    price          INTEGER NOT NULL CHECK (price >= 0),
    portions_left  INTEGER NOT NULL CHECK (portions_left >= 0),
    is_active      INTEGER NOT NULL DEFAULT 1 CHECK (is_active IN (0, 1)),
    updated_at     TEXT    NOT NULL
);

-- Pesanan yang diterima dapur (dibuat worker dari command PrepareOrder)
CREATE TABLE IF NOT EXISTS kitchen_order (
    transaction_id     TEXT PRIMARY KEY,
    correlation_id     TEXT    NOT NULL,
    queue_number       INTEGER UNIQUE,
    status             TEXT    NOT NULL CHECK (status IN
                         ('ACCEPTED', 'REJECTED', 'PREPARING', 'READY', 'PICKED_UP', 'FAILED')),
    status_reason      TEXT,
    aggregate_version  INTEGER NOT NULL CHECK (aggregate_version >= 1),
    customer_ref       TEXT,
    pickup_name        TEXT,
    total_price        INTEGER NOT NULL DEFAULT 0 CHECK (total_price >= 0),
    note               TEXT,
    received_at        TEXT    NOT NULL,
    updated_at         TEXT    NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_kitchen_order_status ON kitchen_order (status);

CREATE TABLE IF NOT EXISTS kitchen_order_item (
    transaction_id  TEXT    NOT NULL REFERENCES kitchen_order (transaction_id),
    menu_id         TEXT    NOT NULL,
    name            TEXT    NOT NULL,
    quantity        INTEGER NOT NULL CHECK (quantity BETWEEN 1 AND 10),
    unit_price      INTEGER NOT NULL CHECK (unit_price >= 0),
    PRIMARY KEY (transaction_id, menu_id)
);

-- Deduplikasi command: message_id UNIQUE. attempts disimpan di DB agar restart
-- tidak mereset anggaran retry.
CREATE TABLE IF NOT EXISTS inbox (
    message_id     TEXT PRIMARY KEY,
    status         TEXT    NOT NULL CHECK (status IN ('RETRYING', 'PROCESSED', 'FAILED')),
    attempts       INTEGER NOT NULL DEFAULT 0,
    last_error     TEXT,
    first_seen_at  TEXT    NOT NULL,
    processed_at   TEXT
);

-- Outbox event Kafka. Ditulis dalam transaksi yang sama dengan perubahan status.
CREATE TABLE IF NOT EXISTS outbox_event (
    event_id           TEXT PRIMARY KEY,
    transaction_id     TEXT    NOT NULL,
    aggregate_version  INTEGER NOT NULL,
    payload            TEXT    NOT NULL,
    status             TEXT    NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'SENT')),
    attempts           INTEGER NOT NULL DEFAULT 0,
    last_error         TEXT,
    created_at         TEXT    NOT NULL,
    sent_at            TEXT,
    UNIQUE (transaction_id, aggregate_version)
);
CREATE INDEX IF NOT EXISTS ix_outbox_event_pending ON outbox_event (status, created_at);

-- Pengaturan runtime yang harus bertahan saat restart (mis. worker PAUSED)
CREATE TABLE IF NOT EXISTS app_setting (
    key         TEXT PRIMARY KEY,
    value       TEXT NOT NULL,
    updated_at  TEXT NOT NULL
);

-- Akun operator B (login sederhana)
CREATE TABLE IF NOT EXISTS users (
    username       TEXT PRIMARY KEY,
    password_hash  TEXT NOT NULL,
    role           TEXT NOT NULL CHECK (role IN ('OPERATOR')),
    created_at     TEXT NOT NULL
);

-- Sesi login: yang disimpan hanya hash token, bukan token aslinya
CREATE TABLE IF NOT EXISTS user_session (
    token_hash  TEXT PRIMARY KEY,
    username    TEXT NOT NULL REFERENCES users (username),
    created_at  TEXT NOT NULL,
    expires_at  TEXT NOT NULL
);
"""


def now_iso() -> str:
    """Waktu sekarang, ISO-8601 dengan zona waktu (TZ container: Asia/Jakarta)."""
    return datetime.now().astimezone().isoformat(timespec="seconds")


def connect(db_path: str) -> sqlite3.Connection:
    # isolation_level=None: transaksi dikelola manual lewat transaction().
    # check_same_thread=False: FastAPI bisa menjalankan dependency dan endpoint di thread
    # berbeda; koneksi tetap hanya dipakai satu request secara berurutan.
    conn = sqlite3.connect(db_path, timeout=5, isolation_level=None, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA busy_timeout = 5000")
    return conn


@contextmanager
def transaction(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    """BEGIN IMMEDIATE ... COMMIT; ROLLBACK jika ada exception."""
    conn.execute("BEGIN IMMEDIATE")
    try:
        yield conn
    except BaseException:
        conn.execute("ROLLBACK")
        raise
    else:
        conn.execute("COMMIT")


def get_setting(db_path: str, key: str, default: str) -> str:
    conn = connect(db_path)
    try:
        row = conn.execute("SELECT value FROM app_setting WHERE key = ?", (key,)).fetchone()
    finally:
        conn.close()
    return row["value"] if row else default


def set_setting(db_path: str, key: str, value: str) -> None:
    conn = connect(db_path)
    try:
        conn.execute(
            "INSERT INTO app_setting (key, value, updated_at) VALUES (?, ?, ?)"
            " ON CONFLICT (key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at",
            (key, value, now_iso()),
        )
    finally:
        conn.close()


def init_db(db_path: str) -> None:
    conn = connect(db_path)
    try:
        conn.execute("PRAGMA journal_mode = WAL")  # baca & tulis bersamaan (API + worker)
        conn.executescript(SCHEMA)
    finally:
        conn.close()
