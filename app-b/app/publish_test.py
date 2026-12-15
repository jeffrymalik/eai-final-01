"""Kirim command PrepareOrder ke RabbitMQ (meniru dispatcher A) untuk uji & demo B.

Contoh (dari host):
    docker compose exec app-b python -m app.publish_test MN-001:2 MN-014:1
    docker compose exec app-b python -m app.publish_test MN-001:1 --copies 2      # duplikat message_id sama
    docker compose exec app-b python -m app.publish_test --invalid                # kontrak invalid
"""

import argparse
import asyncio
import json
import os
import uuid
from datetime import datetime

import aio_pika

from .worker import EXCHANGE, ROUTING_KEY


def build_command(lines: list[tuple[str, int]], pickup_name: str) -> dict:
    items = [{"menu_id": m, "quantity": q, "unit_price": 10000} for m, q in lines]
    return {
        "message_id": str(uuid.uuid4()),
        "message_type": "PrepareOrder",
        "schema_version": 1,
        "correlation_id": str(uuid.uuid4()),
        "transaction_id": str(uuid.uuid4()),
        "occurred_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        "data": {
            "customer_ref": "USR-TEST",
            "pickup_name": pickup_name,
            "items": items,
            "total_price": sum(i["quantity"] * i["unit_price"] for i in items),
            "note": None,
        },
    }


async def run(url: str, cmd: dict, copies: int) -> None:
    body = json.dumps(cmd).encode()
    connection = await aio_pika.connect(url, timeout=5)
    async with connection:
        channel = await connection.channel(publisher_confirms=True, on_return_raises=True)
        exchange = await channel.get_exchange(EXCHANGE)
        for n in range(copies):
            await exchange.publish(
                aio_pika.Message(
                    body=body,
                    content_type="application/json",
                    delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                    message_id=str(cmd.get("message_id", "")),
                    headers={"x-correlation-id": str(cmd.get("correlation_id", ""))},
                ),
                routing_key=ROUTING_KEY,
                mandatory=True,
            )
            print(f"publish #{n + 1} terkonfirmasi broker")
    print(json.dumps({k: cmd.get(k) for k in ("message_id", "transaction_id", "correlation_id")}, indent=2))


def _line(text: str) -> tuple[str, int]:
    menu_id, _, qty = text.partition(":")
    return menu_id, int(qty or 1)


def main() -> None:
    p = argparse.ArgumentParser(description="Publish PrepareOrder uji")
    p.add_argument("items", nargs="*", type=_line, default=[("MN-001", 1)])
    p.add_argument("--copies", type=int, default=1, help="kirim pesan yang SAMA n kali (uji duplikat)")
    p.add_argument("--invalid", action="store_true", help="kirim command yang melanggar schema")
    p.add_argument("--pickup-name", default="Tester")
    args = p.parse_args()

    cmd = build_command(args.items, args.pickup_name)
    if args.invalid:
        cmd["schema_version"] = 99           # versi tidak dikenal
        cmd["data"]["items"][0]["quantity"] = 0  # di luar 1..10
    asyncio.run(run(os.environ["RABBITMQ_URL"], cmd, args.copies))


if __name__ == "__main__":
    main()
