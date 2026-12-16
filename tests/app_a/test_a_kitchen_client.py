"""Klien A -> B dengan server NYATA di proses test (bukan mock):
- gRPC: server KitchenService palsu pada port acak -> sukses, DEADLINE_EXCEEDED, UNAUTHENTICATED.
- REST: http.server lokal -> sukses, timeout, HTTP 500, data rusak, B mati.
"""

import dataclasses
import json
import threading
import time
from concurrent import futures
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import grpc
import pytest


# ---------- gRPC ----------

@pytest.fixture
def grpc_server():
    from app.pb import kantin_pb2, kantin_pb2_grpc

    seen = {}

    class Servicer(kantin_pb2_grpc.KitchenServiceServicer):
        delay = 0.0

        def CheckMenuAvailability(self, request, context):  # noqa: N802
            meta = dict(context.invocation_metadata())
            seen["token"] = meta.get("x-service-token")
            seen["correlation_id"] = request.correlation_id
            if meta.get("x-service-token") != "token-test":
                context.abort(grpc.StatusCode.UNAUTHENTICATED, "token salah")
            time.sleep(self.delay)
            return kantin_pb2.CheckMenuAvailabilityResponse(
                all_available=True,
                items=[kantin_pb2.LineAvailability(menu_id=i.menu_id, available=True, portions_left=10)
                       for i in request.items],
                checked_at="2026-12-16T10:00:00+07:00")

    servicer = Servicer()
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=4))
    kantin_pb2_grpc.add_KitchenServiceServicer_to_server(servicer, server)
    port = server.add_insecure_port("127.0.0.1:0")
    server.start()
    yield port, servicer, seen
    server.stop(0)


def _client(settings, **changes):
    from app.kitchen_client import KitchenClient

    return KitchenClient(dataclasses.replace(settings, **changes))


def test_grpc_berhasil_membawa_token_dan_correlation(settings, grpc_server):
    port, _, seen = grpc_server
    kc = _client(settings, b_grpc_target=f"127.0.0.1:{port}")
    res = kc.check_availability("11111111-1111-4111-8111-111111111111", [("MN-001", 2)])
    kc.close()
    assert res.all_available and res.items[0]["menu_id"] == "MN-001"
    assert seen == {"token": "token-test", "correlation_id": "11111111-1111-4111-8111-111111111111"}


def test_grpc_deadline_terlampaui_504(settings, grpc_server):
    from app.errors import ApiError

    port, servicer, _ = grpc_server
    servicer.delay = 1.5  # > deadline test 0.5 s
    kc = _client(settings, b_grpc_target=f"127.0.0.1:{port}")
    with pytest.raises(ApiError) as exc:
        kc.check_availability("c", [("MN-001", 1)])
    kc.close()
    assert exc.value.status_code == 504 and exc.value.code == "KITCHEN_TIMEOUT"
    assert exc.value.details == {"grpc_status": "DEADLINE_EXCEEDED"}


def test_grpc_token_salah_tidak_dianggap_sukses(settings, grpc_server):
    from app.errors import ApiError

    port, _, _ = grpc_server
    kc = _client(settings, b_grpc_target=f"127.0.0.1:{port}", service_token="salah")
    with pytest.raises(ApiError) as exc:
        kc.check_availability("c", [("MN-001", 1)])
    kc.close()
    assert exc.value.status_code == 502 and exc.value.details["grpc_status"] == "UNAUTHENTICATED"


# ---------- REST ----------

@pytest.fixture
def rest_server():
    behaviour = {"mode": "ok"}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):  # noqa: N802
            behaviour["token"] = self.headers.get("X-Service-Token")
            mode = behaviour["mode"]
            if mode == "slow":
                time.sleep(2)
            if mode == "500":
                self.send_response(500)
                self.end_headers()
                return
            body = (b"{rusak" if mode == "bad" else json.dumps({"items": [
                {"menu_id": "MN-001", "name": "Nasi Goreng", "category": "MAKANAN", "price": 15000,
                 "portions_left": 20, "is_active": True}], "generated_at": "x"}).encode())
            try:
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(body)
            except OSError:
                pass  # klien sudah menutup koneksi karena timeout

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_address[1]}", behaviour
    server.shutdown()


@pytest.mark.parametrize("mode,status,code", [
    ("slow", 504, "KITCHEN_TIMEOUT"),
    ("500", 502, "KITCHEN_UNREACHABLE"),
    ("bad", 502, "KITCHEN_UNREACHABLE"),
])
def test_rest_menu_error_dipetakan(settings, rest_server, mode, status, code):
    from app.errors import ApiError

    url, behaviour = rest_server
    behaviour["mode"] = mode
    kc = _client(settings, b_rest_url=url)
    with pytest.raises(ApiError) as exc:
        kc.fetch_menu()
    kc.close()
    assert (exc.value.status_code, exc.value.code) == (status, code)


def test_rest_menu_berhasil_dengan_service_token(settings, rest_server):
    url, behaviour = rest_server
    kc = _client(settings, b_rest_url=url)
    items = kc.fetch_menu()
    kc.close()
    assert items[0]["menu_id"] == "MN-001" and behaviour["token"] == "token-test"


def test_rest_b_mati_504(settings):
    from app.errors import ApiError

    kc = _client(settings, b_rest_url="http://127.0.0.1:9")  # port tanpa server
    with pytest.raises(ApiError) as exc:
        kc.fetch_menu()
    kc.close()
    assert exc.value.status_code == 504 and exc.value.code in ("KITCHEN_UNREACHABLE", "KITCHEN_TIMEOUT")
