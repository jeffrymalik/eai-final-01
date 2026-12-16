"""Correlation ID di setiap baris log (contracts/contract-api.md §6).

Setiap request HTTP mendapat correlation ID: dari header `X-Correlation-Id` jika ada, jika tidak
dibuat baru (UUID). Nilai ini dicetak di setiap log (`correlation_id=...`), diteruskan ke B
(REST header, metadata gRPC), dan dipakai sebagai correlation_id pesanan saat POST /v1/orders.
"""

import logging
import re
import uuid
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Iterator

from fastapi import FastAPI, Request

HEADER = "X-Correlation-Id"
_current: ContextVar[str | None] = ContextVar("correlation_id", default=None)
_UUID = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")


def get_correlation_id() -> str | None:
    return _current.get()


@contextmanager
def correlation_scope(correlation_id: str | None) -> Iterator[None]:
    token = _current.set(correlation_id)
    try:
        yield
    finally:
        _current.reset(token)


class CorrelationFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        record.correlation_id = _current.get() or "-"
        return True


def setup_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s correlation_id=%(correlation_id)s %(message)s",
    )
    for handler in logging.getLogger().handlers:
        handler.addFilter(CorrelationFilter())


def install_correlation_middleware(app: FastAPI) -> None:
    @app.middleware("http")
    async def _correlation(request: Request, call_next):
        # Hanya UUID yang diterima (schema kontrak mewajibkan format uuid)
        given = (request.headers.get(HEADER) or "").strip()
        cid = given if _UUID.match(given) else str(uuid.uuid4())
        with correlation_scope(cid):
            response = await call_next(request)
        response.headers[HEADER] = cid
        return response
