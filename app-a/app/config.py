"""Konfigurasi Aplikasi A, dibaca dari environment (lihat compose.yaml dan .env.example)."""

import os
from dataclasses import dataclass


def _require(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"Environment variable {name} wajib diisi")
    return value


@dataclass(frozen=True)
class Settings:
    db_path: str
    rabbitmq_url: str
    kafka_bootstrap_servers: str
    kafka_topic_status: str
    kafka_group_id: str
    service_token: str
    student_username: str
    student_password: str
    b_rest_url: str = "http://app-b:8002"
    b_grpc_target: str = "app-b:50051"
    rest_timeout_s: float = 3.0
    grpc_deadline_s: float = 2.0
    contracts_dir: str = "/contracts"


def load_settings() -> Settings:
    return Settings(
        db_path=os.environ.get("DB_PATH", "/data/pemesanan.db"),
        rabbitmq_url=_require("RABBITMQ_URL"),
        kafka_bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        kafka_topic_status=os.environ.get("KAFKA_TOPIC_STATUS", "order.status.changed"),
        kafka_group_id=os.environ.get("KAFKA_GROUP_ID", "pemesanan-a"),
        service_token=_require("SERVICE_TOKEN"),
        student_username=_require("STUDENT_USERNAME"),
        student_password=_require("STUDENT_PASSWORD"),
        b_rest_url=os.environ.get("B_REST_URL", "http://app-b:8002").rstrip("/"),
        b_grpc_target=os.environ.get("B_GRPC_TARGET", "app-b:50051"),
        rest_timeout_s=float(os.environ.get("B_REST_TIMEOUT_S", "3")),
        grpc_deadline_s=float(os.environ.get("B_GRPC_DEADLINE_S", "2")),
        contracts_dir=os.environ.get("CONTRACTS_DIR", "/contracts"),
    )
