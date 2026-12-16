"""Demo Kafka replay (contracts/contract-api.md §3, panduan §5 "Kafka replay").

Membaca SELURUH riwayat topic order.status.changed dengan consumer group BARU
`pemesanan-a-replay-<YYYYMMDD>` (auto_offset_reset=earliest) dan membangun read model terpisah
`order_timeline_replay` di database DEMO terpisah (default /data/pemesanan-replay.db).

Yang TIDAK dilakukan: tidak menyentuh database utama A, tidak mereset group utama `pemesanan-a`,
tidak membuat atau mengirim command PrepareOrder. Jadi transaksi bisnis tidak tergandakan.
Dedup tetap berlaku (event_id UNIQUE), sehingga menjalankan ulang dengan group yang sama hanya
membaca event baru, dan event duplikat tidak membuat baris ganda.

    docker compose exec app-a python -m app.replay                  (group hari ini)
    docker compose exec app-a python -m app.replay --group-suffix 2 (group baru lagi, baca dari awal)
    docker compose exec app-a python -m app.replay --show <transaction_id>
"""

import argparse
import asyncio
import os
import sqlite3
import sys
from datetime import datetime

from aiokafka import AIOKafkaConsumer, TopicPartition

from .db import connect, now_iso, transaction
from .projection import InvalidEvent, load_validator, parse_event

REPLAY_SCHEMA = """
CREATE TABLE IF NOT EXISTS order_timeline_replay (
    event_id           TEXT PRIMARY KEY,
    transaction_id     TEXT    NOT NULL,
    aggregate_version  INTEGER NOT NULL,
    status             TEXT    NOT NULL,
    previous_status    TEXT,
    queue_number       INTEGER,
    reason             TEXT,
    occurred_at        TEXT    NOT NULL,
    kafka_partition    INTEGER NOT NULL,
    kafka_offset       INTEGER NOT NULL,
    consumer_group     TEXT    NOT NULL,
    replayed_at        TEXT    NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_replay_tx ON order_timeline_replay (transaction_id, aggregate_version);

-- Status terakhir per pesanan (dengan version guard yang sama seperti read model utama)
CREATE TABLE IF NOT EXISTS order_status_replay (
    transaction_id     TEXT PRIMARY KEY,
    status             TEXT    NOT NULL,
    aggregate_version  INTEGER NOT NULL,
    queue_number       INTEGER,
    updated_at         TEXT    NOT NULL
);
"""


def init_replay_db(path: str) -> None:
    conn = connect(path)
    try:
        conn.execute("PRAGMA journal_mode = WAL")
        conn.executescript(REPLAY_SCHEMA)
    finally:
        conn.close()


def apply_replay(conn: sqlite3.Connection, event: dict, partition: int, offset: int, group: str) -> bool:
    """Simpan satu event ke read model replay. Return False jika event_id sudah ada (duplikat)."""
    data = event["data"]
    ts = now_iso()
    with transaction(conn):
        cur = conn.execute(
            "INSERT OR IGNORE INTO order_timeline_replay (event_id, transaction_id, aggregate_version, status,"
            " previous_status, queue_number, reason, occurred_at, kafka_partition, kafka_offset, consumer_group,"
            " replayed_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (event["event_id"], event["transaction_id"], event["aggregate_version"], data["status"],
             data.get("previous_status"), data.get("queue_number"), data.get("reason"), event["occurred_at"],
             partition, offset, group, ts),
        )
        if cur.rowcount == 0:
            return False
        conn.execute(
            "INSERT INTO order_status_replay (transaction_id, status, aggregate_version, queue_number, updated_at)"
            " VALUES (?, ?, ?, ?, ?) ON CONFLICT (transaction_id) DO UPDATE SET"
            " status = excluded.status, aggregate_version = excluded.aggregate_version,"
            " queue_number = COALESCE(excluded.queue_number, order_status_replay.queue_number),"
            " updated_at = excluded.updated_at"
            " WHERE excluded.aggregate_version > order_status_replay.aggregate_version",
            (event["transaction_id"], data["status"], event["aggregate_version"],
             data.get("queue_number"), ts),
        )
    return True


async def replay(bootstrap: str, topic: str, group: str, db_path: str, contracts_dir: str, idle_s: float) -> int:
    validator = load_validator(contracts_dir)
    init_replay_db(db_path)
    consumer = AIOKafkaConsumer(topic, bootstrap_servers=bootstrap, group_id=group,
                                enable_auto_commit=False, auto_offset_reset="earliest")
    await consumer.start()
    new = dup = invalid = 0
    conn = connect(db_path)
    print(f"replay topic={topic} group={group} -> {db_path} (berhenti setelah {idle_s:g}s tanpa pesan)")
    try:
        while True:
            batch = await consumer.getmany(timeout_ms=int(idle_s * 1000))
            if not batch:
                break
            for tp, messages in batch.items():
                for msg in messages:
                    try:
                        event = parse_event(msg.value, validator)
                    except InvalidEvent as exc:
                        invalid += 1
                        print(f"  lewati p{msg.partition}@{msg.offset}: {exc}")
                    else:
                        if apply_replay(conn, event, msg.partition, msg.offset, group):
                            new += 1
                        else:
                            dup += 1
                    await consumer.commit({TopicPartition(tp.topic, tp.partition): msg.offset + 1})
    finally:
        await consumer.stop()
    total_tx = conn.execute("SELECT COUNT(*) FROM order_status_replay").fetchone()[0]
    conn.close()
    print(f"selesai: event baru={new}, duplikat={dup}, invalid={invalid}; pesanan di read model replay={total_tx}")
    print("database utama A dan command bisnis tidak disentuh.")
    return 0


def show(db_path: str, transaction_id: str | None) -> int:
    init_replay_db(db_path)
    conn = connect(db_path)
    try:
        if transaction_id:
            rows = conn.execute(
                "SELECT aggregate_version, status, queue_number, reason, occurred_at, kafka_partition, kafka_offset"
                " FROM order_timeline_replay WHERE transaction_id = ? ORDER BY aggregate_version, occurred_at",
                (transaction_id,),
            ).fetchall()
            print(f"timeline replay {transaction_id}:")
            for r in rows:
                print(f"  v{r['aggregate_version']} {r['status']:10} antrean={r['queue_number']} "
                      f"reason={r['reason'] or '-'} at={r['occurred_at']} (p{r['kafka_partition']}@{r['kafka_offset']})")
        else:
            rows = conn.execute(
                "SELECT transaction_id, status, aggregate_version, queue_number FROM order_status_replay"
                " ORDER BY updated_at DESC LIMIT 50").fetchall()
            print("status per pesanan (read model replay, maks 50):")
            for r in rows:
                print(f"  {r['transaction_id']} v{r['aggregate_version']} {r['status']:10} antrean={r['queue_number']}")
    finally:
        conn.close()
    return 0


def main() -> None:
    p = argparse.ArgumentParser(description="Kafka replay ke read model demo terpisah")
    p.add_argument("--group-suffix", default="", help="tambahan nama group, mis. 2 -> pemesanan-a-replay-YYYYMMDD-2")
    p.add_argument("--db", default=os.environ.get("REPLAY_DB_PATH", "/data/pemesanan-replay.db"))
    p.add_argument("--idle", type=float, default=5.0, help="detik tanpa pesan sebelum berhenti")
    p.add_argument("--show", nargs="?", const="", metavar="TRANSACTION_ID",
                   help="tampilkan isi read model replay (tanpa membaca Kafka)")
    args = p.parse_args()

    if args.show is not None:
        sys.exit(show(args.db, args.show or None))

    group = f"pemesanan-a-replay-{datetime.now():%Y%m%d}"
    if args.group_suffix:
        group += f"-{args.group_suffix}"
    if group == os.environ.get("KAFKA_GROUP_ID", "pemesanan-a"):
        sys.exit("menolak memakai group utama")
    sys.exit(asyncio.run(replay(
        os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        os.environ.get("KAFKA_TOPIC_STATUS", "order.status.changed"),
        group, args.db, os.environ.get("CONTRACTS_DIR", "/contracts"), args.idle,
    )))


if __name__ == "__main__":
    main()
