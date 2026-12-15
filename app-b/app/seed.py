"""Data awal sintetis untuk Aplikasi B.

Idempoten: INSERT OR IGNORE, jadi aman dijalankan setiap startup dan tidak menimpa
porsi yang sudah berubah karena pesanan. Untuk mengembalikan porsi ke nilai awal:

    docker compose exec app-b python -m app.seed --reset-portions
"""

import argparse
import logging
import os

from .auth import hash_password
from .db import connect, init_db, now_iso, transaction

log = logging.getLogger("app_b.seed")

# (menu_id, nama, kategori, harga Rp, porsi awal, aktif)
MENU = [
    ("MN-001", "Nasi Goreng Ayam", "MAKANAN", 15000, 20, True),
    ("MN-002", "Mie Goreng Jawa", "MAKANAN", 14000, 15, True),
    ("MN-003", "Ayam Geprek Sambal Bawang", "MAKANAN", 17000, 12, True),
    ("MN-004", "Soto Ayam Lamongan", "MAKANAN", 13000, 10, True),
    ("MN-005", "Nasi Rames Telur Balado", "MAKANAN", 12000, 18, True),
    ("MN-006", "Bakso Urat", "MAKANAN", 15000, 10, True),
    ("MN-007", "Nasi Uduk Komplit", "MAKANAN", 14000, 8, True),
    ("MN-008", "Gado-Gado", "MAKANAN", 12000, 6, True),
    ("MN-009", "Rendang Sapi + Nasi", "MAKANAN", 22000, 3, True),   # porsi sedikit: demo porsi habis
    ("MN-010", "Sate Ayam 10 Tusuk", "MAKANAN", 20000, 0, True),    # porsi 0: demo OUT_OF_STOCK
    ("MN-011", "Nasi Kuning Spesial", "MAKANAN", 16000, 10, False), # nonaktif: demo MENU_INACTIVE
    ("MN-012", "Es Jeruk", "MINUMAN", 6000, 30, True),
    ("MN-013", "Teh Hangat", "MINUMAN", 4000, 40, True),
    ("MN-014", "Es Teh Manis", "MINUMAN", 5000, 40, True),
    ("MN-015", "Kopi Susu Gula Aren", "MINUMAN", 12000, 15, True),
    ("MN-016", "Jus Alpukat", "MINUMAN", 13000, 10, True),
    ("MN-017", "Air Mineral 600 ml", "MINUMAN", 4000, 50, True),
    ("MN-018", "Pisang Goreng (3 pcs)", "CEMILAN", 7000, 20, True),
    ("MN-019", "Tahu Isi (3 pcs)", "CEMILAN", 6000, 20, True),
    ("MN-020", "Risoles Mayo (2 pcs)", "CEMILAN", 8000, 15, True),
    ("MN-021", "Cireng Rujak", "CEMILAN", 7000, 12, True),
    ("MN-022", "Roti Bakar Cokelat Keju", "CEMILAN", 12000, 8, True),
]


def seed(db_path: str, operator_username: str, operator_password: str, reset_portions: bool = False) -> None:
    init_db(db_path)
    conn = connect(db_path)
    ts = now_iso()
    try:
        with transaction(conn):
            conn.executemany(
                "INSERT OR IGNORE INTO menu (menu_id, name, category, price, portions_left, is_active, updated_at)"
                " VALUES (?, ?, ?, ?, ?, ?, ?)",
                [(m[0], m[1], m[2], m[3], m[4], int(m[5]), ts) for m in MENU],
            )
            if reset_portions:
                conn.executemany(
                    "UPDATE menu SET portions_left = ?, is_active = ?, updated_at = ? WHERE menu_id = ?",
                    [(m[4], int(m[5]), ts, m[0]) for m in MENU],
                )
            created = conn.execute(
                "INSERT OR IGNORE INTO users (username, password_hash, role, created_at) VALUES (?, ?, 'OPERATOR', ?)",
                (operator_username, hash_password(operator_password), ts),
            ).rowcount
        total = conn.execute("SELECT COUNT(*) FROM menu").fetchone()[0]
    finally:
        conn.close()
    log.info(
        "seed selesai menu=%d operator=%s%s%s",
        total,
        operator_username,
        " (baru)" if created else " (sudah ada)",
        " porsi direset" if reset_portions else "",
    )


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    parser = argparse.ArgumentParser(description="Seed data sintetis Aplikasi B")
    parser.add_argument("--reset-portions", action="store_true", help="kembalikan porsi & status aktif menu ke nilai awal")
    args = parser.parse_args()
    seed(
        os.environ.get("DB_PATH", "/data/dapur.db"),
        os.environ["OPERATOR_USERNAME"],
        os.environ["OPERATOR_PASSWORD"],
        reset_portions=args.reset_portions,
    )


if __name__ == "__main__":
    main()
