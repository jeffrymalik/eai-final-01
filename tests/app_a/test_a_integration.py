"""Test integrasi A <-> B dengan broker NYATA (REST, gRPC, RabbitMQ, Kafka), dijalankan dari host.

Prasyarat: `docker compose up -d --build`, /health/ready A dan B = 200. Lalu:
    app-a\\.venv\\Scripts\\python -m pytest tests/app_a -q -m integration

Alur: login A -> POST /v1/orders (gRPC pre-check) -> PENDING -> dispatcher A -> RabbitMQ -> worker B
-> outbox B -> Kafka -> consumer A -> ACCEPTED; operator B -> PREPARING -> event v2 -> A.
"""

import json
import time
import urllib.error
import urllib.request
import uuid

import pytest

from conftest import ROOT

pytestmark = pytest.mark.integration

A = "http://127.0.0.1:8001"
B = "http://127.0.0.1:8002"


def _env() -> dict:
    path = ROOT / ".env"
    if not path.exists():
        pytest.skip(".env belum ada (salin dari .env.example)")
    env = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        if "=" in line and not line.lstrip().startswith("#"):
            k, v = line.split("=", 1)
            env[k.strip()] = v.strip()
    return env


ENV = _env()


def http(method, url, body=None, headers=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method,
                                 headers={"Content-Type": "application/json", **(headers or {})})
    try:
        with urllib.request.urlopen(req, timeout=15) as res:
            raw = res.read()
            return res.status, json.loads(raw) if raw else None
    except urllib.error.HTTPError as err:
        raw = err.read()
        return err.code, json.loads(raw) if raw else None


def login(base, username, password):
    status, body = http("POST", f"{base}/v1/auth/login", {"username": username, "password": password})
    assert status == 200, body
    return {"Authorization": f"Bearer {body['access_token']}"}


def wait_for(fn, timeout=40, interval=1):
    end = time.time() + timeout
    last = None
    while time.time() < end:
        ok, last = fn()
        if ok:
            return last
        time.sleep(interval)
    pytest.fail(f"tidak tercapai dalam {timeout}s, terakhir: {last}")


@pytest.fixture(scope="module", autouse=True)
def stack_ready():
    for base in (A, B):
        try:
            status, body = http("GET", f"{base}/health/ready")
        except OSError as exc:
            pytest.skip(f"{base} tidak bisa dihubungi: {exc}")
        if status != 200:
            pytest.skip(f"{base} belum siap: {body}")


def test_happy_path_dua_aplikasi():
    student = login(A, ENV["STUDENT_USERNAME"], ENV["STUDENT_PASSWORD"])
    operator = login(B, ENV["OPERATOR_USERNAME"], ENV["OPERATOR_PASSWORD"])

    status, menu = http("GET", f"{A}/v1/menu", headers=student)
    assert status == 200 and any(m["menu_id"] == "MN-014" for m in menu["items"])

    status, created = http("POST", f"{A}/v1/orders", {"items": [{"menu_id": "MN-014", "quantity": 1}]},
                           {**student, "Idempotency-Key": str(uuid.uuid4())})
    assert status == 202 and created["status"] == "PENDING", created
    tx, cid = created["transaction_id"], created["correlation_id"]

    def accepted():
        _, o = http("GET", f"{A}/v1/orders/{tx}", headers=student)
        return o["status"] == "ACCEPTED", o
    order = wait_for(accepted)
    assert order["aggregate_version"] == 1 and order["queue_number"] is not None
    assert order["dispatch"]["status"] == "SENT"

    # pesanan yang sama terlihat di B dengan correlation_id yang sama
    status, kitchen = http("GET", f"{B}/v1/operator/orders/{tx}", headers=operator)
    assert status == 200 and kitchen["correlation_id"] == cid

    # operator B mengubah status -> event baru (v2) sampai ke A
    status, _ = http("POST", f"{B}/v1/operator/orders/{tx}/status",
                     {"next_status": "PREPARING", "expected_version": 1}, operator)
    assert status == 200

    def preparing():
        _, o = http("GET", f"{A}/v1/orders/{tx}", headers=student)
        return o["status"] == "PREPARING", o
    order = wait_for(preparing)
    assert order["aggregate_version"] == 2
    assert [t["status"] for t in order["timeline"]] == ["PENDING", "ACCEPTED", "PREPARING"]


def test_operator_b_tidak_bisa_pakai_token_mahasiswa():
    student = login(A, ENV["STUDENT_USERNAME"], ENV["STUDENT_PASSWORD"])
    status, _ = http("GET", f"{B}/v1/operator/orders", headers=student)
    assert status == 401
