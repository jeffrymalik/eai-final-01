"""Endpoint operator B (Bearer token, peran OPERATOR).

Langkah 4: kontrol worker PrepareOrder. Endpoint antrean/status pesanan menyusul (langkah 6).
"""

import logging
from enum import Enum

from fastapi import APIRouter, Depends, Request
from pydantic import BaseModel

from .auth import CurrentUser, require_operator

log = logging.getLogger("app_b.operator")


class WorkerStatus(str, Enum):
    RUNNING = "RUNNING"
    PAUSED = "PAUSED"


class WorkerState(BaseModel):
    worker: WorkerStatus
    queue_depth: int | None


router = APIRouter(prefix="/v1/operator", tags=["operator"])

_AUTH = {401: {"description": "Belum login"}, 403: {"description": "Bukan peran operator"}}


async def _state(request: Request) -> WorkerState:
    worker = request.app.state.worker
    return WorkerState(worker=WorkerStatus(worker.desired_state), queue_depth=await worker.queue_depth())


@router.get("/worker", response_model=WorkerState, responses=_AUTH)
async def get_worker(request: Request, _: CurrentUser = Depends(require_operator)) -> WorkerState:
    return await _state(request)


@router.post("/worker/pause", response_model=WorkerState, responses=_AUTH)
async def pause_worker(request: Request, user: CurrentUser = Depends(require_operator)) -> WorkerState:
    log.info("operator=%s pause worker", user.username)
    await request.app.state.worker.pause()
    return await _state(request)


@router.post("/worker/resume", response_model=WorkerState, responses=_AUTH)
async def resume_worker(request: Request, user: CurrentUser = Depends(require_operator)) -> WorkerState:
    log.info("operator=%s resume worker", user.username)
    await request.app.state.worker.resume()
    return await _state(request)
