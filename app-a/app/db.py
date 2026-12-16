"""Database SQLite milik Aplikasi A (tidak pernah dibaca oleh B).

Skema dibuat idempoten (CREATE ... IF NOT EXISTS) setiap startup.
Tabel reliability (outbox_command, processed_events) mengikuti contracts/contract-api.md §5.
"""

import sqlite3
from contextlib import contextmanager
from datetime import datetime
from typing import Iterator

SCHEMA = """
-- Akun mahasiswa (login sederhana). customer_ref dikirim ke B, bukan data pribadi lengkap.
CREATE TABLE IF NOT EXISTS users (
    username       TEXT PRIMARY KEY,
    password_hash  TEXT NOT NULL,
    role           TEXT NOT NULL CHECK (role IN ('STUDENT')),
    customer_ref   TEXT NOT NULL UNIQUE,
    display_name   TEXT NOT NULL,
    created_at     TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS user_session (
    token_hash  TEXT PRIMARY KEY,
    username    TEXT NOT NULL REFERENCES users (username),
    created_at  TEXT NOT NULL,
    expires_at  TEXT NOT NULL
);

-- Pesanan (read model status yang diperbarui dari event Kafka B)
CREATE TABLE IF NOT EXISTS orders (
    transaction_id      TEXT PRIMARY KEY,
    correlation_id      TEXT    NOT NULL,
    username            TEXT    NOT NULL REFERENCES users (username),
    status              TEXT    NOT NULL CHECK (status IN
                          ('PENDING', 'ACCEPTED', 'REJECTED', 'PREPARING', 'READY', 'PICKED_UP', 'FAILED')),
    status_reason       TEXT,
    queue_number        INTEGER,
    estimated_ready_at  TEXT,
    aggregate_version   INTEGER NOT NULL DEFAULT 0 CHECK (aggregate_version >= 0),
    total_price         INTEGER NOT NULL CHECK (total_price >= 0),
    note                TEXT,
    idempotency_key     TEXT,
    created_at          TEXT    NOT NULL,
    updated_at          TEXT    NOT NULL,
    UNIQUE (username, idempotency_key)
);
CREATE INDEX IF NOT EXISTS ix_orders_user ON orders (username, created_at);

CREATE TABLE IF NOT EXISTS order_item (
    transaction_id  TEXT    NOT NULL REFERENCES orders (transaction_id),
    menu_id         TEXT    NOT NULL,
    name            TEXT    NOT NULL,
    quantity        INTEGER NOT NULL CHECK (quantity BETWEEN 1 AND 10),
    unit_price      INTEGER NOT NULL CHECK (unit_price >= 0),
    PRIMARY KEY (transaction_id, menu_id)
);

-- Timeline per pesanan. ignored=1: event versi lama yang tidak menimpa status.
CREATE TABLE IF NOT EXISTS order_timeline (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    transaction_id     TEXT    NOT NULL REFERENCES orders (transaction_id),
    status             TEXT    NOT NULL,
    aggregate_version  INTEGER NOT NULL,
    event_id           TEXT,
    reason             TEXT,
    occurred_at        TEXT    NOT NULL,
    recorded_at        TEXT    NOT NULL,
    ignored            INTEGER NOT NULL DEFAULT 0,
    version_gap        INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS ix_timeline_tx ON order_timeline (transaction_id, id);

-- Outbox command RabbitMQ. Ditulis dalam transaksi yang sama dengan pesanan PENDING.
CREATE TABLE IF NOT EXISTS outbox_command (
    message_id      TEXT PRIMARY KEY,
    transaction_id  TEXT    NOT NULL REFERENCES orders (transaction_id),
    payload         TEXT    NOT NULL,
    status          TEXT    NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'SENT')),
    attempts        INTEGER NOT NULL DEFAULT 0,
    last_error      TEXT,
    created_at      TEXT    NOT NULL,
    sent_at         TEXT
);
CREATE INDEX IF NOT EXISTS ix_outbox_command_pending ON outbox_command (status, created_at);

-- Deduplikasi event Kafka
CREATE TABLE IF NOT EXISTS processed_events (
    event_id      TEXT PRIMARY KEY,
    processed_at  TEXT NOT NULL
);
"""


def now_iso() -> str:
    """Waktu sekarang, ISO-8601 dengan zona waktu (TZ container: Asia/Jakarta)."""
    return datetime.now().astimezone().isoformat(timespec="seconds")


def connect(db_path: str) -> sqlite3.Connection:
    # isolation_level=None: transaksi dikelola manual lewat transaction().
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


def init_db(db_path: str) -> None:
    conn = connect(db_path)
    try:
        conn.execute("PRAGMA journal_mode = WAL")  # API, dispatcher, dan consumer menulis bersamaan
        conn.executescript(SCHEMA)
    finally:
        conn.close()
