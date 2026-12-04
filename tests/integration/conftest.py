"""Integration tests run against a real Postgres, migrated with Alembic.

Start it with `docker compose up -d postgres`. Override the server with
TEST_DATABASE_URL (it must point at a database name the tests may drop).
"""

import asyncio
import os
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack

import pytest
from alembic import command
from alembic.config import Config
from httpx import ASGITransport, AsyncClient
from sqlalchemy import make_url, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, create_async_engine
from sqlalchemy.pool import NullPool

from app.config import Settings
from app.infra.db.tables import Base
from app.main import create_app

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
async def replicas(
    database_url: str, clean_engine: AsyncEngine
) -> AsyncIterator[list[AsyncClient]]:
    """Two independent app instances (own pools) sharing one database, like prod."""
    async with AsyncExitStack() as stack:
        clients = []
        for name in ("replica-1", "replica-2"):
            app = create_app(Settings(database_url=database_url, instance_id=name))
            await stack.enter_async_context(app.router.lifespan_context(app))
            client = AsyncClient(transport=ASGITransport(app=app), base_url="http://test")
            clients.append(await stack.enter_async_context(client))
        yield clients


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
