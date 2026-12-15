"""Correlation ID di setiap baris log (contracts/contract-api.md §6).

Request HTTP boleh membawa header `X-Correlation-Id`; nilainya disimpan di contextvar,
dicetak di setiap log sebagai `correlation_id=...`, dan dikembalikan di header respons.
Worker/gRPC nanti memakai `correlation_scope()` untuk hal yang sama.
"""

import logging
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Iterator

from fastapi import FastAPI, Request

HEADER = "X-Correlation-Id"
_current: ContextVar[str | None] = ContextVar("correlation_id", default=None)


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
        cid = (request.headers.get(HEADER) or "").strip()[:64] or None
        with correlation_scope(cid):
            response = await call_next(request)
        if cid:
            response.headers[HEADER] = cid
        return response
