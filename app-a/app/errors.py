"""Format error seragam sesuai schema `Error` di contracts/openapi-a-pemesanan.yaml."""

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from .correlation import get_correlation_id


class ApiError(Exception):
    def __init__(self, status_code: int, code: str, message: str, details: dict | None = None,
                 headers: dict[str, str] | None = None):
        self.status_code = status_code
        self.code = code
        self.message = message
        self.details = details
        self.headers = headers


def _body(code: str, message: str, details: dict | None = None) -> dict:
    return {"code": code, "message": message, "correlation_id": get_correlation_id(), "details": details}


def install_error_handlers(app: FastAPI) -> None:
    @app.exception_handler(ApiError)
    async def _api_error(_: Request, exc: ApiError) -> JSONResponse:
        return JSONResponse(_body(exc.code, exc.message, exc.details),
                            status_code=exc.status_code, headers=exc.headers)

    @app.exception_handler(RequestValidationError)
    async def _validation_error(_: Request, exc: RequestValidationError) -> JSONResponse:
        # Kontrak A: input tidak valid -> 400 VALIDATION_ERROR
        first = exc.errors()[0] if exc.errors() else {}
        where = ".".join(str(p) for p in first.get("loc", []) if p != "body")
        msg = first.get("msg", "input tidak valid")
        return JSONResponse(_body("VALIDATION_ERROR", f"{where}: {msg}" if where else msg), status_code=400)
