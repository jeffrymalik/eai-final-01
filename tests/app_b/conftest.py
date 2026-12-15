"""Fixture bersama test Aplikasi B.

Jalankan dari root repo (venv app-b):
    app-b\\.venv\\Scripts\\python -m pytest tests/app_b -q                 (unit + contract)
    app-b\\.venv\\Scripts\\python -m pytest tests/app_b -q -m integration  (butuh docker compose up)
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
APP_B = ROOT / "app-b"
CONTRACTS = ROOT / "contracts"

sys.path.insert(0, str(APP_B))
os.environ.setdefault("CONTRACTS_DIR", str(CONTRACTS))


def _ensure_grpc_stubs() -> None:
    """Stub gRPC di-gitignore (dibuat saat build image). Buat juga untuk test di host bila belum ada."""
    pb = APP_B / "app" / "pb"
    if (pb / "kantin_pb2.py").exists():
        return
    pb.mkdir(exist_ok=True)
    (pb / "__init__.py").touch()
    subprocess.run(
        [sys.executable, "-m", "grpc_tools.protoc", f"-Iapp/pb={CONTRACTS}",
         "--python_out=.", "--grpc_python_out=.", str(CONTRACTS / "kantin.proto")],
        cwd=APP_B, check=True,
    )


_ensure_grpc_stubs()


def pytest_configure(config):
    config.addinivalue_line("markers", "integration: butuh stack Compose berjalan (RabbitMQ, Kafka, app-b)")


def pytest_collection_modifyitems(config, items):
    """Test integration hanya jalan jika diminta eksplisit dengan -m integration."""
    if "integration" in (config.getoption("-m") or ""):
        return
    skip = pytest.mark.skip(reason="test integration: jalankan dengan -m integration")
    for item in items:
        if "integration" in item.keywords:
            item.add_marker(skip)


# ---------- fixture unit ----------

@pytest.fixture
def db_path(tmp_path):
    """Database SQLite baru per test, sudah berisi seed (22 menu + operator)."""
    from app.seed import seed

    path = str(tmp_path / "dapur-test.db")
    seed(path, "operator", "rahasia-test")
    return path


@pytest.fixture
def conn(db_path):
    from app.db import connect

    c = connect(db_path)
    yield c
    c.close()


def _load_schema(name: str):
    from jsonschema import Draft202012Validator, FormatChecker

    schema = json.loads((CONTRACTS / "messages" / name).read_text(encoding="utf-8"))
    return Draft202012Validator(schema, format_checker=FormatChecker())


@pytest.fixture(scope="session")
def event_validator():
    return _load_schema("order-status-changed.v1.schema.json")


@pytest.fixture(scope="session")
def command_validator():
    return _load_schema("prepare-order.v1.schema.json")


def make_command(items=(("MN-001", 2),), **overrides) -> dict:
    cmd = {
        "message_id": str(uuid.uuid4()),
        "message_type": "PrepareOrder",
        "schema_version": 1,
        "correlation_id": str(uuid.uuid4()),
        "transaction_id": str(uuid.uuid4()),
        "occurred_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        "data": {
            "customer_ref": "USR-TEST",
            "pickup_name": "Tester",
            "items": [{"menu_id": m, "quantity": q, "unit_price": 10000} for m, q in items],
            "total_price": sum(q * 10000 for _, q in items),
            "note": None,
        },
    }
    cmd.update(overrides)
    return cmd


@pytest.fixture
def command():
    return make_command
