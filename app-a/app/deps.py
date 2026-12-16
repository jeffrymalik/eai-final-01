"""Dependency FastAPI bersama."""

import sqlite3
from typing import Iterator

from fastapi import Request

from .db import connect


def get_conn(request: Request) -> Iterator[sqlite3.Connection]:
    """Satu koneksi SQLite per request (endpoint sync dijalankan di threadpool)."""
    conn = connect(request.app.state.settings.db_path)
    try:
        yield conn
    finally:
        conn.close()
