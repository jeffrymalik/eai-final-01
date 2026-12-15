"""REST menu untuk Backend A: GET /v1/menu (service-to-service, header X-Service-Token)."""

import logging
import sqlite3
from enum import Enum

from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel

from .auth import require_service
from .db import now_iso
from .deps import get_conn
from .errors import ApiError
from .correlation import get_correlation_id

log = logging.getLogger("app_b.menu")


class Category(str, Enum):
    MAKANAN = "MAKANAN"
    MINUMAN = "MINUMAN"
    CEMILAN = "CEMILAN"


class MenuItem(BaseModel):
    menu_id: str
    name: str
    category: Category
    price: int
    portions_left: int
    is_active: bool


class MenuResponse(BaseModel):
    items: list[MenuItem]
    generated_at: str


router = APIRouter(prefix="/v1", tags=["menu"])


@router.get(
    "/menu",
    response_model=MenuResponse,
    dependencies=[Depends(require_service)],
    responses={401: {"description": "Service token salah"}, 503: {"description": "B tidak siap"}},
)
def get_menu(
    category: Category | None = Query(default=None),
    active_only: bool = Query(default=True),
    conn: sqlite3.Connection = Depends(get_conn),
) -> MenuResponse:
    sql = "SELECT menu_id, name, category, price, portions_left, is_active FROM menu WHERE 1=1"
    params: list = []
    if category is not None:
        sql += " AND category = ?"
        params.append(category.value)
    if active_only:
        sql += " AND is_active = 1"
    sql += " ORDER BY menu_id"

    try:
        rows = conn.execute(sql, params).fetchall()
    except sqlite3.Error as exc:
        log.error("menu gagal dibaca: %s", exc)
        raise ApiError(503, "SERVICE_UNAVAILABLE", "Database dapur tidak tersedia",
                       correlation_id=get_correlation_id()) from exc

    items = [MenuItem(**{**dict(r), "is_active": bool(r["is_active"])}) for r in rows]
    log.info("menu dikirim count=%d category=%s active_only=%s", len(items), category.value if category else "ALL", active_only)
    return MenuResponse(items=items, generated_at=now_iso())
