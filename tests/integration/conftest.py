"""Integration tests run against a real Postgres, migrated with Alembic.

Start it with `docker compose up -d postgres`. Override the server with
TEST_DATABASE_URL (it must point at a database name the tests may drop).
"""

import asyncio
import os
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AsyncExitStack
from typing import Any

import pytest
from alembic import command
from alembic.config import Config
from httpx import ASGITransport, AsyncClient
from sqlalchemy import make_url, text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import NullPool

from app.config import Settings
from app.infra.db.session import create_session_factory
from app.infra.db.tables import Base
from app.infra.payment_http import HttpPaymentGateway
from app.main import create_app
from harness.mock_payment.app import MockConfig, create_mock_app
from tests.integration.helpers import Payments, Replica

TEST_DATABASE_URL = os.environ.get(
    "TEST_DATABASE_URL",
    "postgresql+asyncpg://inventory:inventory@localhost:55432/inventory_test",
)


async def _recreate_database(url: str) -> None:
    target = make_url(url)
    admin = create_async_engine(
        target.set(database="postgres"), isolation_level="AUTOCOMMIT", poolclass=NullPool
    )
    async with admin.connect() as conn:
        await conn.execute(text(f'DROP DATABASE IF EXISTS "{target.database}" WITH (FORCE)'))
        await conn.execute(text(f'CREATE DATABASE "{target.database}"'))
    await admin.dispose()


FAST_SAGA = {
    "payment_timeout_seconds": 0.2,
    "lease_ttl_seconds": 0.3,
    "unknown_grace_seconds": 0.3,
    "saga_retry_seconds": 0.05,
    "checkout_wait_seconds": 3.0,
}


@pytest.fixture(scope="session")
def database_url() -> str:
    asyncio.run(_recreate_database(TEST_DATABASE_URL))
    config = Config("alembic.ini")
    config.set_main_option("sqlalchemy.url", TEST_DATABASE_URL)
    command.upgrade(config, "head")
    return TEST_DATABASE_URL


@pytest.fixture
async def engine(database_url: str) -> AsyncIterator[AsyncEngine]:
    engine = create_async_engine(database_url, poolclass=NullPool)
    yield engine
    await engine.dispose()


@pytest.fixture
async def clean_engine(engine: AsyncEngine) -> AsyncEngine:
    """An engine over empty tables, for tests that commit across connections."""
    tables = ", ".join(t.name for t in Base.metadata.sorted_tables)
    async with engine.begin() as conn:
        await conn.execute(text(f"TRUNCATE {tables} RESTART IDENTITY CASCADE"))
    return engine


@pytest.fixture
async def make_replicas(
    database_url: str, clean_engine: AsyncEngine
) -> AsyncIterator[Callable[..., Awaitable[list[AsyncClient]]]]:
    """Start independent app instances (own pools) sharing one database, like prod.

    Background workers are off unless a test turns them on, so tests control timing.
    Saga timings are shrunk so recovery paths run in well under a second.
    """
    async with AsyncExitStack() as stack:
        started = 0

        async def make(
            count: int = 2, *, gateway: Any = None, faults: Any = None, **overrides: Any
        ) -> list[Replica]:
            nonlocal started
            clients = []
            for _ in range(count):
                started += 1
                options = {**FAST_SAGA, "workers_enabled": False, **overrides}
                settings = Settings(
                    database_url=database_url, instance_id=f"replica-{started}", **options
                )
                app = create_app(settings, payment_gateway=gateway, faults=faults)
                await stack.enter_async_context(app.router.lifespan_context(app))
                clients.append(await stack.enter_async_context(Replica(app)))
            return clients

        yield make


@pytest.fixture
async def replicas(make_replicas: Callable[..., Awaitable[list[AsyncClient]]]) -> list[AsyncClient]:
    return await make_replicas()


@pytest.fixture
def sessions(clean_engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    return create_session_factory(clean_engine)


@pytest.fixture
async def session(clean_engine: AsyncEngine) -> AsyncIterator[AsyncSession]:
    """A session over empty tables whose work is always rolled back."""
    async with clean_engine.connect() as conn:
        outer = await conn.begin()
        session = AsyncSession(
            bind=conn, join_transaction_mode="create_savepoint", expire_on_commit=False
        )
        try:
            yield session
        finally:
            await session.close()
            await outer.rollback()


@pytest.fixture
async def make_payments() -> AsyncIterator[Callable[..., Awaitable[Payments]]]:
    """An in-process mock provider plus the real HTTP gateway pointed at it."""
    async with AsyncExitStack() as stack:

        async def make(**config: Any) -> Payments:
            options = {"decline_rate": 0.0, "timeout_rate": 0.0, "timeout_delay_s": 1.0, **config}
            mock = create_mock_app(MockConfig(**options))
            client = AsyncClient(transport=ASGITransport(app=mock), base_url="http://payments")
            await stack.enter_async_context(client)
            return Payments(
                client, HttpPaymentGateway(client, FAST_SAGA["payment_timeout_seconds"])
            )

        yield make


@pytest.fixture
async def payments(make_payments: Callable[..., Awaitable[Payments]]) -> Payments:
    return await make_payments()
