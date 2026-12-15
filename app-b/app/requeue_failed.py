"""Baca & pulihkan pesan di queue gagal dapur.prepare-order.failed (prosedur manual operator).

    # lihat isi queue gagal (tidak menghapus apa pun)
    docker compose exec app-b python -m app.requeue_failed

    # pindahkan satu pesan (berdasarkan message_id) kembali ke queue utama
    docker compose exec app-b python -m app.requeue_failed --move <message_id>

    # pindahkan semua pesan RETRY_EXHAUSTED (setelah penyebabnya diperbaiki)
    docker compose exec app-b python -m app.requeue_failed --move-all --reason RETRY_EXHAUSTED

Urutan aman per pesan: publish ke kantin.commands/order.prepare -> TUNGGU confirm broker ->
baru ACK pesan di queue gagal. Jika publish gagal, pesan tetap di queue gagal.
Pesan INVALID_COMMAND isinya sendiri yang salah; memindahkannya tanpa perbaikan hanya akan
membuatnya gagal lagi (script memberi peringatan).
"""

import argparse
import asyncio
import json
import os
import sys

import aio_pika

from .worker import EXCHANGE, FAILED_QUEUE, ROUTING_KEY

_DROP_HEADERS = {"x-fail-reason", "x-fail-detail", "x-attempts", "x-last-error", "x-death",
                 "x-first-death-exchange", "x-first-death-queue", "x-first-death-reason",
                 "x-last-death-exchange", "x-last-death-queue", "x-last-death-reason"}


def _str(value) -> str:
    return value.decode() if isinstance(value, bytes) else str(value)


def _summary(msg: aio_pika.abc.AbstractIncomingMessage) -> dict:
    h = msg.headers or {}
    try:
        body = json.loads(msg.body)
        txid = body.get("transaction_id") if isinstance(body, dict) else None
    except (json.JSONDecodeError, UnicodeDecodeError):
        txid = None
    return {
        "message_id": msg.message_id,
        "transaction_id": txid,
        "reason": _str(h.get("x-fail-reason", "?")),
        "attempts": h.get("x-attempts"),
        "detail": _str(h.get("x-fail-detail", ""))[:120],
    }


async def run(url: str, move_ids: set[str], move_all: bool, reason: str | None) -> int:
    connection = await aio_pika.connect(url, timeout=5)
    async with connection:
        channel = await connection.channel(publisher_confirms=True, on_return_raises=True)
        queue = await channel.declare_queue(FAILED_QUEUE, passive=True)
        exchange = await channel.get_exchange(EXCHANGE)

        held: list[aio_pika.abc.AbstractIncomingMessage] = []
        moved = 0
        # Ambil semua pesan tanpa ACK (tetap milik queue sampai di-ACK / dikembalikan)
        while (msg := await queue.get(no_ack=False, fail=False)) is not None:
            info = _summary(msg)
            want = msg.message_id in move_ids or (move_all and (reason is None or info["reason"] == reason))
            if not want:
                held.append(msg)
                print(f"  [tetap] {info}")
                continue
            if info["reason"] == "INVALID_COMMAND":
                print(f"  PERINGATAN: {info['message_id']} INVALID_COMMAND, isi pesan tidak berubah "
                      "sehingga akan gagal lagi kecuali kontrak/pengirim sudah diperbaiki.")
            headers = {k: v for k, v in (msg.headers or {}).items() if k not in _DROP_HEADERS}
            headers["x-requeued-from-failed"] = True
            try:
                await exchange.publish(
                    aio_pika.Message(
                        body=msg.body, content_type="application/json",
                        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                        message_id=msg.message_id, correlation_id=msg.correlation_id, headers=headers,
                    ),
                    routing_key=ROUTING_KEY,
                    mandatory=True,
                )
            except Exception as exc:  # noqa: BLE001
                print(f"  [GAGAL dipindah, tetap di queue gagal] {info['message_id']}: {exc}")
                held.append(msg)
                continue
            await msg.ack()  # baru dihapus dari queue gagal setelah broker mengonfirmasi publish
            moved += 1
            print(f"  [DIPINDAH ke {EXCHANGE}/{ROUTING_KEY}] {info}")

        for msg in held:
            await msg.nack(requeue=True)

    print(f"\n{FAILED_QUEUE}: {moved} dipindah, {len(held)} tetap")
    return 0 if moved or not (move_ids or move_all) else 1


def main() -> None:
    p = argparse.ArgumentParser(description="Lihat / pulihkan queue gagal PrepareOrder")
    p.add_argument("--move", nargs="*", default=[], metavar="MESSAGE_ID", help="message_id yang dipindah")
    p.add_argument("--move-all", action="store_true", help="pindahkan semua (bisa difilter --reason)")
    p.add_argument("--reason", choices=["INVALID_COMMAND", "RETRY_EXHAUSTED"])
    args = p.parse_args()
    sys.exit(asyncio.run(run(os.environ["RABBITMQ_URL"], set(args.move), args.move_all, args.reason)))


if __name__ == "__main__":
    main()
