"""The one place where domain errors become HTTP status codes."""

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from sqlalchemy.exc import DBAPIError

from app.api.schemas import ErrorResponse
from app.domain.errors import (
    DomainError,
    IdempotencyKeyReused,
    NotFound,
    OutOfStock,
    RequestInProgress,
    ReservationNotActive,
    StockContention,
    UnknownSku,
)

_STATUS: dict[type[DomainError], int] = {
    OutOfStock: 409,
    StockContention: 409,
    UnknownSku: 422,
    IdempotencyKeyReused: 422,
    NotFound: 404,
    ReservationNotActive: 409,
    RequestInProgress: 409,
}


def to_http(exc: DomainError) -> tuple[int, ErrorResponse]:
    status = next((code for cls, code in _STATUS.items() if isinstance(exc, cls)), 400)
    return status, ErrorResponse(error=exc.code, message=str(exc), details=exc.details())


async def _handle(_: Request, exc: Exception) -> JSONResponse:
    assert isinstance(exc, DomainError)
    status, body = to_http(exc)
    return JSONResponse(body.model_dump(), status_code=status)


# Postgres aborted the transaction to break a deadlock or a serialization
# conflict. Nothing was written, so the same request may simply be sent again.
TRANSIENT_SQLSTATES = {"40P01", "40001"}


async def _handle_db_error(_: Request, exc: Exception) -> JSONResponse:
    assert isinstance(exc, DBAPIError)
    if getattr(exc.orig, "sqlstate", None) not in TRANSIENT_SQLSTATES:
        raise exc
    body = ErrorResponse(
        error="TRANSIENT_CONFLICT",
        message="the database aborted this request to resolve a conflict; retry it",
    )
    return JSONResponse(body.model_dump(), status_code=503, headers={"Retry-After": "1"})


def install_error_handlers(app: FastAPI) -> None:
    app.add_exception_handler(DomainError, _handle)
    app.add_exception_handler(DBAPIError, _handle_db_error)
