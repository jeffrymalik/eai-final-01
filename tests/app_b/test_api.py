"""Test REST B (menu, auth operator, transisi status) memakai TestClient tanpa broker.

TestClient dipakai tanpa `with`, jadi lifespan (worker RabbitMQ, gRPC, Kafka) tidak dijalankan.
"""

import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.db import connect
from app.main import app
from app.prepare_order import process_command

SERVICE_TOKEN = "token-layanan-test"


@pytest.fixture
def client(db_path):
    app.state.settings = Settings(
        db_path=db_path, rabbitmq_url="amqp://unused", kafka_bootstrap_servers="unused:9092",
        kafka_topic_status="order.status.changed", service_token=SERVICE_TOKEN,
        operator_username="operator", operator_password="rahasia-test",
    )
    return TestClient(app)


@pytest.fixture
def operator_headers(client):
    res = client.post("/v1/auth/login", json={"username": "operator", "password": "rahasia-test"})
    assert res.status_code == 200
    return {"Authorization": f"Bearer {res.json()['access_token']}"}


@pytest.fixture
def accepted_order(db_path, command):
    cmd = command(items=[("MN-001", 1)])
    c = connect(db_path)
    process_command(c, cmd)
    c.close()
    return cmd["transaction_id"]


# ---------- REST untuk A ----------

@pytest.mark.parametrize("headers", [{}, {"X-Service-Token": "salah"}])
def test_menu_menolak_tanpa_service_token_yang_benar(client, headers):
    res = client.get("/v1/menu", headers=headers)
    assert res.status_code == 401
    assert res.json()["code"] == "INVALID_SERVICE_TOKEN"


def test_menu_dengan_service_token_dan_filter(client):
    h = {"X-Service-Token": SERVICE_TOKEN}
    all_active = client.get("/v1/menu", headers=h).json()["items"]
    drinks = client.get("/v1/menu?category=MINUMAN", headers=h).json()["items"]
    with_inactive = client.get("/v1/menu?active_only=false", headers=h).json()["items"]

    assert len(all_active) == 21 and len(with_inactive) == 22
    assert drinks and all(m["category"] == "MINUMAN" for m in drinks)
    assert all(m["is_active"] for m in all_active)


# ---------- akses operator ----------

def test_login_salah_dan_tindakan_operator_tanpa_login_ditolak(client, accepted_order):
    assert client.post("/v1/auth/login", json={"username": "operator", "password": "salah"}).status_code == 401
    res = client.post(f"/v1/operator/orders/{accepted_order}/status",
                      json={"next_status": "PREPARING", "expected_version": 1})
    assert res.status_code == 401
    # service token A bukan identitas operator
    res = client.get("/v1/operator/orders", headers={"X-Service-Token": SERVICE_TOKEN})
    assert res.status_code == 401


# ---------- transisi status ----------

def test_alur_status_operator_menaikkan_versi_dan_menulis_event(client, operator_headers, accepted_order, db_path):
    url = f"/v1/operator/orders/{accepted_order}/status"
    for version, nxt in [(1, "PREPARING"), (2, "READY"), (3, "PICKED_UP")]:
        res = client.post(url, json={"next_status": nxt, "expected_version": version}, headers=operator_headers)
        assert res.status_code == 200, res.text
        assert (res.json()["status"], res.json()["aggregate_version"]) == (nxt, version + 1)

    detail = client.get(f"/v1/operator/orders/{accepted_order}", headers=operator_headers).json()
    assert [(t["aggregate_version"], t["status"]) for t in detail["timeline"]] == \
        [(1, "ACCEPTED"), (2, "PREPARING"), (3, "READY"), (4, "PICKED_UP")]
    event_ids = {t["event_id"] for t in detail["timeline"]}
    assert len(event_ids) == 4, "setiap perubahan status = event_id baru"


def test_transisi_tidak_valid_409(client, operator_headers, accepted_order):
    res = client.post(f"/v1/operator/orders/{accepted_order}/status",
                      json={"next_status": "READY", "expected_version": 1}, headers=operator_headers)
    assert res.status_code == 409
    assert res.json()["code"] == "INVALID_TRANSITION"


def test_expected_version_usang_409_dan_tidak_menulis_event(client, operator_headers, accepted_order, db_path):
    url = f"/v1/operator/orders/{accepted_order}/status"
    assert client.post(url, json={"next_status": "PREPARING", "expected_version": 1},
                       headers=operator_headers).status_code == 200
    res = client.post(url, json={"next_status": "READY", "expected_version": 1}, headers=operator_headers)

    assert res.status_code == 409
    assert res.json()["code"] == "VERSION_CONFLICT"
    c = connect(db_path)
    n = c.execute("SELECT COUNT(*) FROM outbox_event WHERE transaction_id = ?", (accepted_order,)).fetchone()[0]
    c.close()
    assert n == 2  # ACCEPTED + PREPARING saja


def test_pesanan_tidak_ada_404(client, operator_headers):
    res = client.post("/v1/operator/orders/00000000-0000-4000-8000-000000000000/status",
                      json={"next_status": "PREPARING", "expected_version": 1}, headers=operator_headers)
    assert res.status_code == 404
