"""Fixture bersama test Aplikasi A.

Jalankan dari root repo (venv app-a), TERPISAH dari test B (keduanya memakai paket `app`):
    app-a\\.venv\\Scripts\\python -m pytest tests/app_a -q                 (unit + contract)
    app-a\\.venv\\Scripts\\python -m pytest tests/app_a -q -m integration  (butuh docker compose up)
"""

import json
import os
import subprocess
import sys
import uuid
from datetime import datetime
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
APP_A = ROOT / "app-a"
CONTRACTS = ROOT / "contracts"

sys.path.insert(0, str(APP_A))
os.environ.setdefault("CONTRACTS_DIR", str(CONTRACTS))


def _ensure_grpc_stubs() -> None:
    """Stub gRPC di-gitignore (dibuat saat build image). Buat juga untuk test di host bila belum ada."""
    pb = APP_A / "app" / "pb"
    if (pb / "kantin_pb2.py").exists():
        return
    pb.mkdir(exist_ok=True)
    (pb / "__init__.py").touch()
    subprocess.run(
        [sys.executable, "-m", "grpc_tools.protoc", f"-Iapp/pb={CONTRACTS}",
         "--python_out=.", "--grpc_python_out=.", str(CONTRACTS / "kantin.proto")],
        cwd=APP_A, check=True,
    )


_ensure_grpc_stubs()


def pytest_configure(config):
    config.addinivalue_line("markers", "integration: butuh stack Compose berjalan (RabbitMQ, Kafka, app-a, app-b)")


def pytest_collection_modifyitems(config, items):
    if "integration" in (config.getoption("-m") or ""):
        return
    skip = pytest.mark.skip(reason="test integration: jalankan dengan -m integration")
    for item in items:
        if "integration" in item.keywords:
            item.add_marker(skip)


STUDENT_PASSWORD = "rahasia-test"


@pytest.fixture
def settings(tmp_path):
    from app.config import Settings

    return Settings(
        db_path=str(tmp_path / "pemesanan-test.db"),
        rabbitmq_url="amqp://tidak-dipakai/",
        kafka_bootstrap_servers="tidak-dipakai:9092",
        kafka_topic_status="order.status.changed",
        kafka_group_id="pemesanan-a",
        service_token="token-test",
        student_username="mahasiswa",
        student_password=STUDENT_PASSWORD,
        b_rest_url="http://127.0.0.1:9",
        b_grpc_target="127.0.0.1:9",
        rest_timeout_s=1.0,
        grpc_deadline_s=0.5,
        contracts_dir=str(CONTRACTS),
    )


@pytest.fixture
def db_path(settings):
    from app.seed import seed

    seed(settings.db_path, settings.student_username, settings.student_password)
    return settings.db_path


@pytest.fixture
def conn(db_path):
    from app.db import connect

    c = connect(db_path)
    yield c
    c.close()


@pytest.fixture(scope="session")
def command_validator():
    from jsonschema import Draft202012Validator, FormatChecker

    schema = json.loads((CONTRACTS / "messages" / "prepare-order.v1.schema.json").read_text(encoding="utf-8"))
    return Draft202012Validator(schema, format_checker=FormatChecker())


@pytest.fixture(scope="session")
def event_validator():
    from app.projection import load_validator

    return load_validator(str(CONTRACTS))


def make_event(transaction_id: str, version: int, status: str, previous=None, **data) -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "OrderStatusChanged",
        "schema_version": 1,
        "correlation_id": str(uuid.uuid4()),
        "transaction_id": transaction_id,
        "aggregate_version": version,
        "occurred_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        "data": {"status": status, "previous_status": previous, "queue_number": data.get("queue_number"),
                 "reason": data.get("reason"), "estimated_ready_at": None},
    }


def insert_pending_order(conn, username: str = "mahasiswa") -> str:
    """Pesanan PENDING v0 langsung di DB (tanpa API), untuk test projection."""
    from app.db import now_iso

    tx = str(uuid.uuid4())
    ts = now_iso()
    conn.execute(
        "INSERT INTO orders (transaction_id, correlation_id, username, status, aggregate_version, total_price,"
        " created_at, updated_at) VALUES (?, ?, ?, 'PENDING', 0, 10000, ?, ?)",
        (tx, str(uuid.uuid4()), username, ts, ts),
    )
    return tx
