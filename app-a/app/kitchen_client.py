"""Klien A -> B: REST GET /v1/menu (timeout 3 s) dan gRPC CheckMenuAvailability (deadline 2 s).

Keduanya membawa identitas layanan (service token) dari environment backend A, tidak pernah
dari browser. Semua kegagalan diterjemahkan ke ApiError dengan kode kontrak A, sehingga UI
tidak pernah menampilkan sukses palsu:

  REST  timeout                         -> 504 KITCHEN_TIMEOUT
        B tidak bisa dihubungi          -> 504 KITCHEN_UNREACHABLE
        B membalas error / data rusak   -> 502 KITCHEN_UNREACHABLE
  gRPC  DEADLINE_EXCEEDED               -> 504 KITCHEN_TIMEOUT   (pesanan TIDAK disimpan)
        UNAVAILABLE                     -> 503 KITCHEN_UNREACHABLE
        INVALID_ARGUMENT                -> 400 VALIDATION_ERROR
        lainnya (mis. UNAUTHENTICATED)  -> 502 KITCHEN_UNREACHABLE
"""

import json
import logging
import socket
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass

import grpc

from .config import Settings
from .correlation import get_correlation_id
from .errors import ApiError
from .pb import kantin_pb2, kantin_pb2_grpc

log = logging.getLogger("app_a.kitchen")

_MENU_FIELDS = {"menu_id": str, "name": str, "category": str, "price": int, "portions_left": int,
                "is_active": bool}


@dataclass
class Availability:
    all_available: bool
    items: list[dict]
    checked_at: str


def validate_menu_payload(payload: object) -> list[dict]:
    """Pastikan jawaban B sesuai kontrak sebelum diteruskan ke UI. Raise ValueError jika tidak."""
    if not isinstance(payload, dict) or not isinstance(payload.get("items"), list):
        raise ValueError("field items tidak ada")
    items = []
    for raw in payload["items"]:
        if not isinstance(raw, dict):
            raise ValueError("item menu bukan objek")
        for key, typ in _MENU_FIELDS.items():
            if not isinstance(raw.get(key), typ) or (typ is int and isinstance(raw.get(key), bool)):
                raise ValueError(f"item menu: field {key} tidak valid")
        items.append({k: raw[k] for k in _MENU_FIELDS})
    return items


class KitchenClient:
    def __init__(self, settings: Settings):
        self.settings = settings
        self._channel = grpc.insecure_channel(settings.b_grpc_target)
        self._stub = kantin_pb2_grpc.KitchenServiceStub(self._channel)

    def close(self) -> None:
        self._channel.close()

    # ---------- REST ----------

    def fetch_menu(self, category: str | None = None, active_only: bool = True) -> list[dict]:
        query = {"active_only": "true" if active_only else "false"}
        if category:
            query["category"] = category
        url = f"{self.settings.b_rest_url}/v1/menu?{urllib.parse.urlencode(query)}"
        req = urllib.request.Request(url, headers={
            "Accept": "application/json",
            "X-Service-Token": self.settings.service_token,
            "X-Correlation-Id": get_correlation_id() or "",
        })
        timeout = self.settings.rest_timeout_s
        try:
            with urllib.request.urlopen(req, timeout=timeout) as res:
                raw = res.read()
        except urllib.error.HTTPError as err:
            log.warning("REST menu B membalas HTTP %s", err.code)
            raise ApiError(502, "KITCHEN_UNREACHABLE", f"Dapur membalas error HTTP {err.code}") from err
        except (TimeoutError, socket.timeout) as err:
            log.warning("REST menu B timeout %.1fs", timeout)
            raise ApiError(504, "KITCHEN_TIMEOUT", f"Dapur tidak merespons dalam {timeout:g} detik") from err
        except urllib.error.URLError as err:
            if isinstance(err.reason, (TimeoutError, socket.timeout)):
                log.warning("REST menu B timeout %.1fs", timeout)
                raise ApiError(504, "KITCHEN_TIMEOUT", f"Dapur tidak merespons dalam {timeout:g} detik") from err
            log.warning("REST menu B tidak bisa dihubungi: %s", err.reason)
            raise ApiError(504, "KITCHEN_UNREACHABLE", "Layanan dapur tidak tersedia") from err
        except OSError as err:  # mis. koneksi diputus di tengah jalan
            log.warning("REST menu B gagal: %s", err)
            raise ApiError(504, "KITCHEN_UNREACHABLE", "Layanan dapur tidak tersedia") from err

        try:
            items = validate_menu_payload(json.loads(raw))
        except ValueError as err:  # JSONDecodeError juga turunan ValueError
            log.warning("REST menu B tidak sesuai kontrak: %s", err)
            raise ApiError(502, "KITCHEN_UNREACHABLE", "Data menu dari dapur tidak valid") from err
        log.info("REST menu B ok count=%d", len(items))
        return items

    # ---------- gRPC ----------

    def check_availability(self, correlation_id: str, lines: list[tuple[str, int]]) -> Availability:
        req = kantin_pb2.CheckMenuAvailabilityRequest(
            correlation_id=correlation_id,
            items=[kantin_pb2.OrderLine(menu_id=m, quantity=q) for m, q in lines],
        )
        deadline = self.settings.grpc_deadline_s
        try:
            resp = self._stub.CheckMenuAvailability(
                req, timeout=deadline, metadata=[("x-service-token", self.settings.service_token)])
        except grpc.RpcError as err:
            code = err.code()
            log.warning("gRPC CheckMenuAvailability gagal %s: %s", code.name, err.details())
            if code == grpc.StatusCode.DEADLINE_EXCEEDED:
                raise ApiError(504, "KITCHEN_TIMEOUT",
                               f"Dapur tidak merespons dalam {deadline:g} detik, coba lagi",
                               details={"grpc_status": code.name}) from err
            if code == grpc.StatusCode.UNAVAILABLE:
                raise ApiError(503, "KITCHEN_UNREACHABLE", "Layanan dapur tidak tersedia, coba lagi",
                               details={"grpc_status": code.name}) from err
            if code == grpc.StatusCode.INVALID_ARGUMENT:
                raise ApiError(400, "VALIDATION_ERROR", err.details() or "Permintaan tidak valid",
                               details={"grpc_status": code.name}) from err
            raise ApiError(502, "KITCHEN_UNREACHABLE", "Dapur menolak pemeriksaan menu",
                           details={"grpc_status": code.name}) from err

        items = [{"menu_id": i.menu_id, "available": i.available, "portions_left": i.portions_left,
                  "reason": i.reason or None} for i in resp.items]
        log.info("gRPC CheckMenuAvailability all_available=%s", resp.all_available)
        return Availability(resp.all_available, items, resp.checked_at)
