import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from sqlalchemy.exc import DBAPIError

from app.api.errors import install_error_handlers


class FakeDriverError(Exception):
    def __init__(self, sqlstate: str | None) -> None:
        super().__init__(sqlstate)
        self.sqlstate = sqlstate


def app_raising(sqlstate: str | None, cause: BaseException | None = None) -> FastAPI:
    app = FastAPI()
    install_error_handlers(app)

    @app.get("/boom")
    async def boom() -> None:
        driver_error = FakeDriverError(sqlstate)
        driver_error.__cause__ = cause
        raise DBAPIError("UPDATE stock ...", None, driver_error)

    return app


@pytest.mark.parametrize("sqlstate", ["40P01", "40001"])
async def test_deadlock_and_serialization_failures_are_retryable(sqlstate: str) -> None:
    async with AsyncClient(
        transport=ASGITransport(app_raising(sqlstate)), base_url="http://t"
    ) as c:
        response = await c.get("/boom")
    assert response.status_code == 503
    assert response.headers["Retry-After"] == "1"
    assert response.json()["error"] == "TRANSIENT_CONFLICT"


async def test_other_database_errors_stay_server_errors() -> None:
    transport = ASGITransport(app_raising("23505"), raise_app_exceptions=False)
    async with AsyncClient(transport=transport, base_url="http://t") as c:
        assert (await c.get("/boom")).status_code == 500


@pytest.mark.parametrize(
    ("sqlstate", "cause"),
    [
        ("57P01", None),  # terminating connection due to administrator command
        ("57P03", None),  # the database system is starting up / shutting down
        ("08006", None),  # connection failure
        (None, ConnectionRefusedError(111, "Connection refused")),
    ],
)
async def test_database_restart_is_retryable_not_a_500(
    sqlstate: str | None, cause: BaseException | None
) -> None:
    async with AsyncClient(
        transport=ASGITransport(app_raising(sqlstate, cause)), base_url="http://t"
    ) as c:
        response = await c.get("/boom")
    assert response.status_code == 503
    assert response.headers["Retry-After"] == "1"
    assert response.json()["error"] == "DATABASE_UNAVAILABLE"
