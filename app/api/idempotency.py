"""Idempotent execution of single-transaction writes.

The key is claimed, the action runs, and the exact response bytes are stored,
all in one transaction. So either everything happened and a replay returns the
same bytes, or nothing happened and a retry runs fresh. Business failures (409,
422) are stored too: a replay returns the original answer, not a new attempt.
"""

import hashlib
from collections.abc import Awaitable, Callable

from fastapi import Response
from pydantic import BaseModel

from app.api.errors import to_http
from app.domain.errors import DomainError, IdempotencyKeyReused
from app.infra.db.uow import UnitOfWork

Action = Callable[[UnitOfWork], Awaitable[tuple[int, BaseModel]]]

REPLAY_HEADER = "Idempotent-Replayed"


def request_hash(body: BaseModel) -> str:
    return hashlib.sha256(body.model_dump_json().encode()).hexdigest()


async def run_idempotent(
    uow: UnitOfWork, endpoint: str, key: str, body: BaseModel, action: Action
) -> Response:
    fingerprint = request_hash(body)
    async with uow:
        existing = await uow.idempotency.claim(endpoint, key, fingerprint)
        if existing is not None:
            if existing.request_hash != fingerprint:
                status, error = to_http(IdempotencyKeyReused())
                return _json(status, error.model_dump_json())
            assert existing.response_code is not None and existing.response_body is not None
            response = _json(existing.response_code, existing.response_body)
            response.headers[REPLAY_HEADER] = "true"
            return response

        try:
            async with uow.savepoint():
                status, result = await action(uow)
        except DomainError as exc:
            status, result = to_http(exc)

        payload = result.model_dump_json()
        await uow.idempotency.complete(endpoint, key, status_code=status, body=payload)
        await uow.commit()
    return _json(status, payload)


def _json(status: int, payload: str) -> Response:
    return Response(content=payload, status_code=status, media_type="application/json")
