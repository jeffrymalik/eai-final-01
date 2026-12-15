"""Test integrasi B dengan broker NYATA (RabbitMQ + Kafka), dijalankan dari host.

Prasyarat: `docker compose up -d` dan /health/ready B = 200. Lalu:
    app-b\\.venv\\Scripts\\python -m pytest tests/app_b -q -m integration

Command dikirim lewat RabbitMQ Management HTTP API (port 15672) seperti dispatcher A, lalu hasilnya
dicek lewat API operator B. Timeline `delivery=SENT` berarti Kafka sudah mengonfirmasi event.
Hanya memakai stdlib (urllib) dan nilai dari .env.
"""

import base64
import json
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

import pytest

from conftest import ROOT, make_command

pytestmark = pytest.mark.integration

B = "http://127.0.0.1:8002"
RABBIT = "http://127.0.0.1:15672/api"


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


def http(method: str, url: str, body=None, headers=None, auth=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method, headers={"Content-Type": "application/json",
                                                                          **(headers or {})})
    if auth:
        req.add_header("Authorization", "Basic " + base64.b64encode(f"{auth[0]}:{auth[1]}".encode()).decode())
    try:
        with urllib.request.urlopen(req, timeout=10) as res:
            raw = res.read()
            return res.status, json.loads(raw) if raw else None
    except urllib.error.HTTPError as err:
        raw = err.read()
        return err.code, json.loads(raw) if raw else None


RABBIT_AUTH = (ENV.get("RABBITMQ_USER", ""), ENV.get("RABBITMQ_PASSWORD", ""))


def publish(cmd: dict) -> None:
    """Publish ke exchange kantin.commands, routing key order.prepare (seperti A)."""
    status, res = http("POST", f"{RABBIT}/exchanges/%2F/kantin.commands/publish", {
        "properties": {"message_id": cmd.get("message_id", ""), "delivery_mode": 2,
                       "content_type": "application/json",
                       "headers": {"x-correlation-id": cmd.get("correlation_id", "")}},
        "routing_key": "order.prepare",
        "payload": json.dumps(cmd),
        "payload_encoding": "string",
    }, auth=RABBIT_AUTH)
    assert status == 200 and res["routed"], f"publish gagal: {status} {res}"


def queue_messages(name: str) -> int:
    status, res = http("GET", f"{RABBIT}/queues/%2F/{name}", auth=RABBIT_AUTH)
    assert status == 200
    return res.get("messages", 0)


def wait_for(fn, timeout=20, interval=0.5):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = fn()
        if last:
            return last
        time.sleep(interval)
    pytest.fail(f"kondisi tidak tercapai dalam {timeout}s (terakhir: {last})")


@pytest.fixture(scope="module")
def op():
    status, _ = http("GET", f"{B}/health/ready")
    if status != 200:
        pytest.skip("stack belum siap: /health/ready B != 200")
    status, res = http("POST", f"{B}/v1/auth/login",
                       {"username": ENV["OPERATOR_USERNAME"], "password": ENV["OPERATOR_PASSWORD"]})
    assert status == 200
    return {"Authorization": f"Bearer {res['access_token']}"}


def order(op, txid):
    status, res = http("GET", f"{B}/v1/operator/orders/{txid}", headers=op)
    return res if status == 200 else None


def portions(menu_id):
    _, res = http("GET", f"{B}/v1/menu?active_only=false", headers={"X-Service-Token": ENV["SERVICE_TOKEN"]})
    return next(m["portions_left"] for m in res["items"] if m["menu_id"] == menu_id)


def test_happy_path_rabbitmq_ke_kafka_lalu_status_operator(op):
    cmd = make_command(items=[("MN-017", 1)])
    publish(cmd)

    o = wait_for(lambda: (x := order(op, cmd["transaction_id"])) and x["timeline"]
                 and x["timeline"][-1]["delivery"] == "SENT" and x)
    assert o["status"] == "ACCEPTED" and o["correlation_id"] == cmd["correlation_id"]

    status, _ = http("POST", f"{B}/v1/operator/orders/{cmd['transaction_id']}/status",
                     {"next_status": "PREPARING", "expected_version": 1}, headers=op)
    assert status == 200
    o = wait_for(lambda: (x := order(op, cmd["transaction_id"])) and len(x["timeline"]) == 2
                 and x["timeline"][-1]["delivery"] == "SENT" and x)
    assert [(t["aggregate_version"], t["status"]) for t in o["timeline"]] == [(1, "ACCEPTED"), (2, "PREPARING")]


def test_duplikat_dari_broker_efek_bisnis_sekali(op):
    before = portions("MN-017")
    cmd = make_command(items=[("MN-017", 2)])
    for _ in range(3):
        publish(cmd)

    wait_for(lambda: (x := order(op, cmd["transaction_id"])) and x["status"] == "ACCEPTED")
    time.sleep(2)  # beri waktu dua salinan lain diproses (dan diabaikan)
    assert portions("MN-017") == before - 2
    assert len(order(op, cmd["transaction_id"])["timeline"]) == 1


def test_command_invalid_masuk_queue_gagal(op):
    before = queue_messages("dapur.prepare-order.failed")
    cmd = make_command(schema_version=99)
    publish(cmd)

    wait_for(lambda: queue_messages("dapur.prepare-order.failed") > before)
    o = wait_for(lambda: order(op, cmd["transaction_id"]))
    assert (o["status"], o["status_reason"]) == ("FAILED", "INVALID_COMMAND")


def test_worker_pause_command_mengantre_lalu_diproses_saat_resume(op):
    assert http("POST", f"{B}/v1/operator/worker/pause", headers=op)[0] == 200
    try:
        cmd = make_command(items=[("MN-017", 1)])
        publish(cmd)
        _, w = wait_for(lambda: (r := http("GET", f"{B}/v1/operator/worker", headers=op))[1]["queue_depth"] >= 1 and r)
        assert w["worker"] == "PAUSED"
        time.sleep(2)
        assert order(op, cmd["transaction_id"]) is None, "worker PAUSED tidak boleh memproses"
        assert http("GET", f"{B}/v1/menu", headers={"X-Service-Token": ENV["SERVICE_TOKEN"]})[0] == 200, \
            "API B tetap hidup saat worker dijeda"
    finally:
        assert http("POST", f"{B}/v1/operator/worker/resume", headers=op)[0] == 200

    o = wait_for(lambda: order(op, cmd["transaction_id"]))
    assert o["status"] == "ACCEPTED"
