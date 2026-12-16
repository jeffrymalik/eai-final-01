"""Data awal sintetis untuk Aplikasi A: akun mahasiswa demo.

Idempoten (INSERT OR IGNORE), aman dijalankan setiap startup. Menu tidak di-seed di A:
menu milik B dan diambil lewat REST GET /v1/menu.

Akun pertama memakai STUDENT_USERNAME dari .env; akun lain (mahasiswa2..mahasiswa10)
memakai password yang sama (STUDENT_PASSWORD). Akun kedua berguna untuk membuktikan
mahasiswa tidak bisa melihat pesanan milik orang lain.

    docker compose exec app-a python -m app.seed      (tidak wajib, sudah otomatis saat start)
"""

import logging
import os

from .auth import hash_password
from .db import connect, init_db, now_iso, transaction

log = logging.getLogger("app_a.seed")

# (customer_ref, nama tampilan) — data sintetis
STUDENTS = [
    ("USR-0001", "Budi Santoso"),
    ("USR-0002", "Siti Rahma"),
    ("USR-0003", "Andi Pratama"),
    ("USR-0004", "Dewi Lestari"),
    ("USR-0005", "Rizky Maulana"),
    ("USR-0006", "Putri Ayu"),
    ("USR-0007", "Fajar Nugroho"),
    ("USR-0008", "Nadia Putri"),
    ("USR-0009", "Yoga Saputra"),
    ("USR-0010", "Intan Permata"),
]


def seed(db_path: str, student_username: str, student_password: str) -> None:
    init_db(db_path)
    ts = now_iso()
    pw_hash = hash_password(student_password)  # satu hash cukup: semua akun demo berpassword sama
    rows = []
    for i, (ref, name) in enumerate(STUDENTS, start=1):
        username = student_username if i == 1 else f"mahasiswa{i}"
        rows.append((username, pw_hash, "STUDENT", ref, name, ts))
    conn = connect(db_path)
    try:
        with transaction(conn):
            conn.executemany(
                "INSERT OR IGNORE INTO users (username, password_hash, role, customer_ref, display_name, created_at)"
                " VALUES (?, ?, ?, ?, ?, ?)",
                rows,
            )
        count = conn.execute("SELECT COUNT(*) FROM users").fetchone()[0]
    finally:
        conn.close()
    log.info("seed selesai: %d akun mahasiswa", count)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    seed(os.environ.get("DB_PATH", "/data/pemesanan.db"),
         os.environ["STUDENT_USERNAME"], os.environ["STUDENT_PASSWORD"])
