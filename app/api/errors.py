"""The one place where domain errors become HTTP status codes."""

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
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
# The database is restarting or the connection dropped (08 connection
# exception, 57P operator intervention). A transaction cut off here either
# committed with its idempotency key or not at all, so a retry is safe too.
UNAVAILABLE_SQLSTATE_PREFIXES = ("08", "57P")


def _database_unavailable(exc: DBAPIError) -> bool:
    if exc.connection_invalidated:
        return True
    cause: BaseException | None = exc.orig
    while cause is not None:
        if isinstance(cause, OSError):
            return True
        if str(getattr(cause, "sqlstate", "") or "").startswith(UNAVAILABLE_SQLSTATE_PREFIXES):
            return True
        cause = cause.__cause__
    return False


async def _handle_db_error(_: Request, exc: Exception) -> JSONResponse:
    assert isinstance(exc, DBAPIError)
    if getattr(exc.orig, "sqlstate", None) in TRANSIENT_SQLSTATES:
        body = ErrorResponse(
            error="TRANSIENT_CONFLICT",
            message="the database aborted this request to resolve a conflict; retry it",
        )
    elif _database_unavailable(exc):
        body = ErrorResponse(
            error="DATABASE_UNAVAILABLE",
            message="the database is unreachable or restarting; retry with the same key",
        )
    else:
        raise exc
    return JSONResponse(body.model_dump(), status_code=503, headers={"Retry-After": "1"})


async def _handle_invalid(_: Request, exc: Exception) -> JSONResponse:
    """422 in the usual error shape. The input is not echoed back: it may be
    large, or a float such as NaN that JSON cannot carry."""
    assert isinstance(exc, RequestValidationError)
    errors = [
        {"loc": [str(part) for part in e["loc"]], "msg": e["msg"], "type": e["type"]}
        for e in exc.errors()
    ]
    body = ErrorResponse(
        error="INVALID_REQUEST", message="request failed validation", details={"errors": errors}
    )
    return JSONResponse(body.model_dump(), status_code=422)


def install_error_handlers(app: FastAPI) -> None:
    app.add_exception_handler(RequestValidationError, _handle_invalid)
    app.add_exception_handler(DomainError, _handle)
    app.add_exception_handler(DBAPIError, _handle_db_error)
