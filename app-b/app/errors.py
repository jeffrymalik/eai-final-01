"""Format error seragam sesuai schema `Error` di contracts/openapi-b-dapur.yaml."""

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse


class ApiError(Exception):
    def __init__(self, status_code: int, code: str, message: str, correlation_id: str | None = None,
                 headers: dict[str, str] | None = None):
        self.status_code = status_code
        self.code = code
        self.message = message
        self.correlation_id = correlation_id
        self.headers = headers


def _body(code: str, message: str, correlation_id: str | None = None) -> dict:
    return {"code": code, "message": message, "correlation_id": correlation_id}


def install_error_handlers(app: FastAPI) -> None:
    @app.exception_handler(ApiError)
    async def _api_error(_: Request, exc: ApiError) -> JSONResponse:
        return JSONResponse(_body(exc.code, exc.message, exc.correlation_id),
                            status_code=exc.status_code, headers=exc.headers)

    @app.exception_handler(RequestValidationError)
    async def _validation_error(_: Request, exc: RequestValidationError) -> JSONResponse:
        first = exc.errors()[0] if exc.errors() else {}
        where = ".".join(str(p) for p in first.get("loc", []) if p != "body")
        msg = f"{where}: {first.get('msg', 'input tidak valid')}" if where else first.get("msg", "input tidak valid")
        return JSONResponse(_body("VALIDATION_ERROR", msg), status_code=422)
