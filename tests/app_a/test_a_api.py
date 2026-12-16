"""API A tanpa broker: auth, buat pesanan (outbox satu transaksi), idempotency, error B yang jujur.

B diganti FakeKitchen; perilaku klien gRPC/REST nyata dites di test_a_kitchen_client.py.
"""

import json

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from conftest import STUDENT_PASSWORD

MENU = [
    {"menu_id": "MN-001", "name": "Nasi Goreng Ayam", "category": "MAKANAN", "price": 15000, "portions_left": 20, "is_active": True},
    {"menu_id": "MN-009", "name": "Rendang Sapi + Nasi", "category": "MAKANAN", "price": 22000, "portions_left": 3, "is_active": True},
    {"menu_id": "MN-014", "name": "Es Teh Manis", "category": "MINUMAN", "price": 5000, "portions_left": 40, "is_active": True},
]


class FakeKitchen:
    def __init__(self):
        self.grpc_error = None
        self.rest_error = None
        self.grpc_calls = []

    def fetch_menu(self, category=None, active_only=True):
        if self.rest_error:
            raise self.rest_error
        return [m for m in MENU if category in (None, m["category"])]

    def check_availability(self, correlation_id, lines):
        from app.kitchen_client import Availability

        self.grpc_calls.append((correlation_id, lines))
        if self.grpc_error:
            raise self.grpc_error
        stock = {m["menu_id"]: m["portions_left"] for m in MENU}
        items = []
        for menu_id, qty in lines:
            left = stock.get(menu_id)
            reason = "MENU_NOT_FOUND" if left is None else ("INSUFFICIENT_PORTIONS" if left < qty else None)
            items.append({"menu_id": menu_id, "available": reason is None, "portions_left": left or 0, "reason": reason})
        return Availability(all(i["available"] for i in items), items, "2026-12-16T10:00:00+07:00")


@pytest.fixture
def kitchen():
    return FakeKitchen()


@pytest.fixture
def client(settings, db_path, kitchen):
    from app import auth, orders
    from app.correlation import install_correlation_middleware
    from app.errors import install_error_handlers

    app = FastAPI()  # tanpa lifespan: tidak menyambung ke RabbitMQ/Kafka
    install_error_handlers(app)
    install_correlation_middleware(app)
    app.include_router(auth.router)
    app.include_router(orders.router)
    app.state.settings = settings
    app.state.kitchen = kitchen
    return TestClient(app)


def _login(client, username="mahasiswa"):
    res = client.post("/v1/auth/login", json={"username": username, "password": STUDENT_PASSWORD})
    assert res.status_code == 200, res.text
    return {"Authorization": f"Bearer {res.json()['access_token']}"}


@pytest.fixture
def auth(client):
    return _login(client)


def test_tanpa_login_ditolak(client):
    assert client.get("/v1/menu").status_code == 401
    assert client.post("/v1/orders", json={"items": [{"menu_id": "MN-001", "quantity": 1}]}).status_code == 401
    assert client.get("/v1/orders", headers={"Authorization": "Bearer palsu"}).status_code == 401


def test_password_salah_ditolak(client):
    res = client.post("/v1/auth/login", json={"username": "mahasiswa", "password": "salah"})
    assert res.status_code == 401 and res.json()["code"] == "UNAUTHORIZED"


def test_menu_diteruskan_dari_b(client, auth):
    res = client.get("/v1/menu", headers=auth)
    assert res.status_code == 200
    assert [m["menu_id"] for m in res.json()["items"]] == ["MN-001", "MN-009", "MN-014"]


def test_menu_b_timeout_tidak_sukses_palsu(client, auth, kitchen):
    from app.errors import ApiError

    kitchen.rest_error = ApiError(504, "KITCHEN_TIMEOUT", "Dapur tidak merespons dalam 3 detik")
    res = client.get("/v1/menu", headers=auth)
    assert res.status_code == 504
    body = res.json()
    assert body["code"] == "KITCHEN_TIMEOUT" and body["correlation_id"]


def test_buat_pesanan_pending_dan_outbox_satu_transaksi(client, auth, conn, kitchen, command_validator):
    res = client.post("/v1/orders", headers=auth, json={
        "items": [{"menu_id": "MN-001", "quantity": 2}, {"menu_id": "MN-014", "quantity": 1}], "note": " tidak pedas "})
    assert res.status_code == 202, res.text
    body = res.json()
    assert body["status"] == "PENDING"
    tx, cid = body["transaction_id"], body["correlation_id"]

    order = conn.execute("SELECT * FROM orders WHERE transaction_id = ?", (tx,)).fetchone()
    assert (order["status"], order["aggregate_version"], order["total_price"]) == ("PENDING", 0, 35000)
    outbox = conn.execute("SELECT * FROM outbox_command WHERE transaction_id = ?", (tx,)).fetchall()
    assert len(outbox) == 1 and outbox[0]["status"] == "PENDING"

    command = json.loads(outbox[0]["payload"])
    command_validator.validate(command)  # sesuai kontrak PrepareOrder v1
    assert command["message_id"] == outbox[0]["message_id"]
    assert command["correlation_id"] == cid == kitchen.grpc_calls[0][0]  # correlation_id sama di gRPC & command
    assert command["data"]["customer_ref"] == "USR-0001"
    assert command["data"]["note"] == "tidak pedas"

    detail = client.get(f"/v1/orders/{tx}", headers=auth).json()
    assert detail["status"] == "PENDING" and detail["timeline"][0]["status"] == "PENDING"
    assert detail["dispatch"]["status"] == "PENDING"


def test_idempotency_key_tidak_membuat_dua_pesanan(client, auth, conn):
    payload = {"items": [{"menu_id": "MN-001", "quantity": 1}]}
    h = {**auth, "Idempotency-Key": "klik-ganda-1"}
    a = client.post("/v1/orders", headers=h, json=payload)
    b = client.post("/v1/orders", headers=h, json=payload)
    assert a.json()["transaction_id"] == b.json()["transaction_id"]
    assert conn.execute("SELECT COUNT(*) FROM outbox_command").fetchone()[0] == 1


def test_precheck_menu_habis_409_dan_tidak_disimpan(client, auth, conn):
    res = client.post("/v1/orders", headers=auth, json={"items": [{"menu_id": "MN-009", "quantity": 5}]})
    assert res.status_code == 409
    assert res.json()["details"]["items"][0]["reason"] == "INSUFFICIENT_PORTIONS"
    assert conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0] == 0


@pytest.mark.parametrize("status,code", [(504, "KITCHEN_TIMEOUT"), (503, "KITCHEN_UNREACHABLE")])
def test_grpc_gagal_pesanan_tidak_disimpan(client, auth, conn, kitchen, status, code):
    from app.errors import ApiError

    kitchen.grpc_error = ApiError(status, code, "Dapur tidak merespons")
    res = client.post("/v1/orders", headers=auth, json={"items": [{"menu_id": "MN-001", "quantity": 1}]})
    assert res.status_code == status and res.json()["code"] == code
    assert conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0] == 0
    assert conn.execute("SELECT COUNT(*) FROM outbox_command").fetchone()[0] == 0


@pytest.mark.parametrize("payload", [
    {"items": []},
    {"items": [{"menu_id": "MN-001", "quantity": 11}]},
    {"items": [{"menu_id": "MN-001", "quantity": 0}]},
    {"items": [{"menu_id": "MN-001", "quantity": 1}, {"menu_id": "MN-001", "quantity": 2}]},
    {"items": [{"menu_id": "MN-001", "quantity": 1}], "note": "x" * 201},
])
def test_input_tidak_valid_400(client, auth, kitchen, payload):
    res = client.post("/v1/orders", headers=auth, json=payload)
    assert res.status_code == 400 and res.json()["code"] == "VALIDATION_ERROR"
    assert kitchen.grpc_calls == []  # tidak memanggil B untuk input yang jelas salah


def test_mahasiswa_lain_tidak_bisa_melihat_pesanan(client, auth):
    tx = client.post("/v1/orders", headers=auth, json={"items": [{"menu_id": "MN-001", "quantity": 1}]}).json()["transaction_id"]
    other = _login(client, "mahasiswa2")
    assert client.get(f"/v1/orders/{tx}", headers=other).status_code == 404
    assert client.get("/v1/orders", headers=other).json() == []
    assert len(client.get("/v1/orders", headers=auth).json()) == 1


def test_status_dari_event_terlihat_di_api(client, auth, conn):
    from app.projection import apply_event
    from conftest import make_event

    tx = client.post("/v1/orders", headers=auth, json={"items": [{"menu_id": "MN-001", "quantity": 1}]}).json()["transaction_id"]
    apply_event(conn, make_event(tx, 1, "ACCEPTED", queue_number=12))
    detail = client.get(f"/v1/orders/{tx}", headers=auth).json()
    assert (detail["status"], detail["queue_number"], detail["aggregate_version"]) == ("ACCEPTED", 12, 1)
    assert [t["status"] for t in detail["timeline"]] == ["PENDING", "ACCEPTED"]
