"""Klien gRPC kecil untuk uji & demo (meniru panggilan Backend A, deadline 2 s).

Contoh (dari host):
    docker compose exec app-b python -m app.grpc_client MN-001:2 MN-014:1
    docker compose exec app-b python -m app.grpc_client MN-009:5 --deadline 0.5
    docker compose exec app-b python -m app.grpc_client MN-001:1 --token salah
"""

import argparse
import asyncio
import os
import sys
import uuid

import grpc

from .pb import kantin_pb2, kantin_pb2_grpc


async def run(target: str, token: str, lines: list[tuple[str, int]], deadline: float) -> int:
    cid = str(uuid.uuid4())
    req = kantin_pb2.CheckMenuAvailabilityRequest(
        correlation_id=cid,
        items=[kantin_pb2.OrderLine(menu_id=m, quantity=q) for m, q in lines],
    )
    print(f"-> {target} CheckMenuAvailability correlation_id={cid} deadline={deadline}s")
    async with grpc.aio.insecure_channel(target) as channel:
        stub = kantin_pb2_grpc.KitchenServiceStub(channel)
        try:
            resp = await stub.CheckMenuAvailability(req, timeout=deadline, metadata=[("x-service-token", token)])
        except grpc.aio.AioRpcError as err:
            print(f"<- ERROR {err.code().name}: {err.details()}")
            return 1
    print(f"<- all_available={resp.all_available} checked_at={resp.checked_at}")
    for it in resp.items:
        print(f"   {it.menu_id:7} available={it.available!s:5} portions_left={it.portions_left:3} {it.reason}")
    return 0


def _line(text: str) -> tuple[str, int]:
    menu_id, _, qty = text.partition(":")
    return menu_id, int(qty or 1)


def main() -> None:
    p = argparse.ArgumentParser(description="Uji CheckMenuAvailability")
    p.add_argument("items", nargs="*", type=_line, help="MENU_ID:QTY, contoh MN-001:2")
    p.add_argument("--target", default="localhost:50051")
    p.add_argument("--token", default=os.environ.get("SERVICE_TOKEN", ""))
    p.add_argument("--deadline", type=float, default=2.0, help="detik (A memakai 2)")
    args = p.parse_args()
    sys.exit(asyncio.run(run(args.target, args.token, args.items, args.deadline)))


if __name__ == "__main__":
    main()
