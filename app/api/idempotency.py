"""Idempotent execution of writes.

Single-transaction writes (`run_idempotent`): the key is claimed, the action
runs, and the exact response bytes are stored, all in one transaction. Either
everything happened and a replay returns the same bytes, or nothing happened
and a retry runs fresh. Business failures (409, 422) are stored too, so a
replay returns the original answer instead of a new attempt.

Multi-step writes (checkout): the saga stores the answer when it first reaches
an answerable state, possibly on another replica after a crash. Callers then
`wait_for_answer`, which also covers a replay arriving while the first call is
still running.
"""

import asyncio
import hashlib
from collections.abc import Awaitable, Callable

from fastapi import Response
from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.api.errors import to_http
from app.domain.enums import IdempotencyStatus
from app.domain.errors import DomainError, IdempotencyKeyReused, RequestInProgress
from app.infra.db.tables import IdempotencyRecord
from app.infra.db.uow import UnitOfWork

Action = Callable[[UnitOfWork], Awaitable[tuple[int, BaseModel]]]

REPLAY_HEADER = "Idempotent-Replayed"


def request_hash(body: BaseModel) -> str:
    return hashlib.sha256(body.model_dump_json().encode()).hexdigest()


def json_response(status: int, payload: str) -> Response:
    return Response(content=payload, status_code=status, media_type="application/json")


def error_response(exc: DomainError) -> Response:
    status, error = to_http(exc)
    return json_response(status, error.model_dump_json())


def replay(record: IdempotencyRecord) -> Response:
    assert record.response_code is not None and record.response_body is not None
    response = json_response(record.response_code, record.response_body)
    response.headers[REPLAY_HEADER] = "true"
    return response


async def run_idempotent(
    uow: UnitOfWork, endpoint: str, key: str, body: BaseModel, action: Action
) -> Response:
    fingerprint = request_hash(body)
    async with uow:
        existing = await uow.idempotency.claim(endpoint, key, fingerprint)
        if existing is not None:
            if existing.request_hash != fingerprint:
                return error_response(IdempotencyKeyReused())
            return replay(existing)

        try:
            async with uow.savepoint():
                status, result = await action(uow)
        except DomainError as exc:
            status, result = to_http(exc)

        payload = result.model_dump_json()
        await uow.idempotency.complete(endpoint, key, status_code=status, body=payload)
        await uow.commit()
    return json_response(status, payload)


async def wait_for_answer(
    sessions: async_sessionmaker[AsyncSession],
    endpoint: str,
    key: str,
    *,
    timeout_s: float,
    replayed: bool,
) -> Response:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_s
    delay = 0.02
    while True:
        async with UnitOfWork(sessions) as uow:
            record = await uow.idempotency.get(endpoint, key)
        if record is not None and record.status == IdempotencyStatus.DONE:
            if replayed:
                return replay(record)
            assert record.response_code is not None and record.response_body is not None
            return json_response(record.response_code, record.response_body)
        if loop.time() >= deadline:
            response = error_response(RequestInProgress())
            response.headers["Retry-After"] = "1"
            return response
        await asyncio.sleep(delay)
        delay = min(delay * 2, 0.5)
