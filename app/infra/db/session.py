from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)


def create_engine(url: str, *, pool_size: int = 20) -> AsyncEngine:
    # No pre-ping: it costs a round trip on every checkout of a connection. A
    # connection broken by a database restart fails one request instead, which
    # the client retries with the same idempotency key; recycling bounds age.
    return create_async_engine(url, pool_size=pool_size, max_overflow=10, pool_recycle=1800)


def create_session_factory(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(engine, expire_on_commit=False)
