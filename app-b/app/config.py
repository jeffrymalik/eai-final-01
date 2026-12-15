"""Konfigurasi Aplikasi B, dibaca dari environment (lihat compose.yaml dan .env.example)."""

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
    service_token: str
    operator_username: str
    operator_password: str
    grpc_port: int = 50051
    grpc_simulated_delay_ms: int = 0
    contracts_dir: str = "/contracts"
    worker_simulate_transient_error: bool = False


def load_settings() -> Settings:
    return Settings(
        contracts_dir=os.environ.get("CONTRACTS_DIR", "/contracts"),
        worker_simulate_transient_error=os.environ.get("WORKER_SIMULATE_TRANSIENT_ERROR", "0") == "1",
        grpc_port=int(os.environ.get("GRPC_PORT", "50051")),
        grpc_simulated_delay_ms=int(os.environ.get("GRPC_SIMULATED_DELAY_MS", "0")),
        operator_username=_require("OPERATOR_USERNAME"),
        operator_password=_require("OPERATOR_PASSWORD"),
        db_path=os.environ.get("DB_PATH", "/data/dapur.db"),
        rabbitmq_url=_require("RABBITMQ_URL"),
        kafka_bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        kafka_topic_status=os.environ.get("KAFKA_TOPIC_STATUS", "order.status.changed"),
        service_token=_require("SERVICE_TOKEN"),
    )
