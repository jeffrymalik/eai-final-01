"""Login mahasiswa A.

- Password di-hash dengan scrypt (stdlib), format: scrypt$<salt hex>$<hash hex>.
- Token sesi acak, yang disimpan di DB hanya SHA-256-nya. Berlaku 8 jam.
- `require_student` dipakai semua endpoint /v1/menu dan /v1/orders:
    tanpa token / token salah / kedaluwarsa -> 401, peran bukan STUDENT -> 403.
"""

import hashlib
import hmac
import secrets
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timedelta

from fastapi import APIRouter, Depends
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel, Field

from .db import transaction
from .deps import get_conn
from .errors import ApiError

SESSION_TTL = timedelta(hours=8)
_SCRYPT = {"n": 2**14, "r": 8, "p": 1, "dklen": 32}


def hash_password(password: str) -> str:
    salt = secrets.token_bytes(16)
    digest = hashlib.scrypt(password.encode(), salt=salt, **_SCRYPT)
    return f"scrypt${salt.hex()}${digest.hex()}"


def verify_password(password: str, stored: str) -> bool:
    try:
        scheme, salt_hex, digest_hex = stored.split("$")
    except ValueError:
        return False
    if scheme != "scrypt":
        return False
    digest = hashlib.scrypt(password.encode(), salt=bytes.fromhex(salt_hex), **_SCRYPT)
    return hmac.compare_digest(digest.hex(), digest_hex)


# Dipakai saat username tidak ada, supaya waktu respons sama.
_DUMMY_HASH = hash_password(secrets.token_hex(8))


def _token_hash(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


@dataclass(frozen=True)
class CurrentUser:
    username: str
    role: str
    customer_ref: str
    display_name: str


def login(conn: sqlite3.Connection, username: str, password: str) -> tuple[str, str, sqlite3.Row]:
    row = conn.execute("SELECT * FROM users WHERE username = ?", (username,)).fetchone()
    ok = verify_password(password, row["password_hash"] if row else _DUMMY_HASH)
    if not row or not ok:
        raise ApiError(401, "UNAUTHORIZED", "Username atau password salah")

    token = secrets.token_urlsafe(32)
    now = datetime.now().astimezone()
    expires_at = (now + SESSION_TTL).isoformat(timespec="seconds")
    with transaction(conn):
        conn.execute("DELETE FROM user_session WHERE expires_at < ?", (now.isoformat(timespec="seconds"),))
        conn.execute(
            "INSERT INTO user_session (token_hash, username, created_at, expires_at) VALUES (?, ?, ?, ?)",
            (_token_hash(token), username, now.isoformat(timespec="seconds"), expires_at),
        )
    return token, expires_at, row


def _unauthorized(message: str) -> ApiError:
    return ApiError(401, "UNAUTHORIZED", message, headers={"WWW-Authenticate": "Bearer"})


_bearer = HTTPBearer(auto_error=False)


def current_user(
    creds: HTTPAuthorizationCredentials | None = Depends(_bearer),
    conn: sqlite3.Connection = Depends(get_conn),
) -> CurrentUser:
    if creds is None or creds.scheme.lower() != "bearer":
        raise _unauthorized("Perlu login (header Authorization: Bearer <token>)")
    row = conn.execute(
        "SELECT u.username, u.role, u.customer_ref, u.display_name, s.expires_at FROM user_session s"
        " JOIN users u ON u.username = s.username WHERE s.token_hash = ?",
        (_token_hash(creds.credentials),),
    ).fetchone()
    if row is None:
        raise _unauthorized("Token tidak dikenal")
    if datetime.fromisoformat(row["expires_at"]) <= datetime.now().astimezone():
        raise _unauthorized("Sesi kedaluwarsa, silakan login lagi")
    return CurrentUser(row["username"], row["role"], row["customer_ref"], row["display_name"])


def require_student(user: CurrentUser = Depends(current_user)) -> CurrentUser:
    if user.role != "STUDENT":
        raise ApiError(403, "UNAUTHORIZED", "Tindakan ini hanya untuk mahasiswa")
    return user


class LoginRequest(BaseModel):
    username: str = Field(min_length=1, max_length=50)
    password: str = Field(min_length=1, max_length=200)


class LoginResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"
    expires_at: str
    username: str
    display_name: str
    role: str


class MeResponse(BaseModel):
    username: str
    display_name: str
    customer_ref: str
    role: str


router = APIRouter(prefix="/v1/auth", tags=["auth"])


@router.post("/login", response_model=LoginResponse,
             responses={401: {"description": "Username atau password salah"}})
def post_login(body: LoginRequest, conn: sqlite3.Connection = Depends(get_conn)) -> LoginResponse:
    token, expires_at, row = login(conn, body.username, body.password)
    return LoginResponse(access_token=token, expires_at=expires_at, username=row["username"],
                         display_name=row["display_name"], role=row["role"])


@router.post("/logout", status_code=204)
def post_logout(
    creds: HTTPAuthorizationCredentials | None = Depends(_bearer),
    conn: sqlite3.Connection = Depends(get_conn),
) -> None:
    if creds is not None:
        conn.execute("DELETE FROM user_session WHERE token_hash = ?", (_token_hash(creds.credentials),))


@router.get("/me", response_model=MeResponse, responses={401: {"description": "Belum login"}})
def get_me(user: CurrentUser = Depends(current_user)) -> MeResponse:
    return MeResponse(username=user.username, display_name=user.display_name,
                      customer_ref=user.customer_ref, role=user.role)
