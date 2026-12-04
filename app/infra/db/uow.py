from datetime import datetime
from types import TracebackType
from typing import Self

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, AsyncSessionTransaction, async_sessionmaker

from app.infra.db.repositories import (
    IdempotencyRepository,
    OrderRepository,
    ReservationRepository,
    StatsRepository,
    StockRepository,
)


class UnitOfWork:
    """One database transaction per use case, exposing the repositories.

    Nothing is persisted unless `commit()` is called; leaving the block rolls
    back whatever was not committed.
    """

    session: AsyncSession
    stock: StockRepository
    reservations: ReservationRepository
    idempotency: IdempotencyRepository
    orders: OrderRepository
    stats: StatsRepository

    def __init__(self, sessions: async_sessionmaker[AsyncSession]) -> None:
        self._sessions = sessions

    async def __aenter__(self) -> Self:
        self.session = self._sessions()
        self.stock = StockRepository(self.session)
        self.reservations = ReservationRepository(self.session)
        self.idempotency = IdempotencyRepository(self.session)
        self.orders = OrderRepository(self.session)
        self.stats = StatsRepository(self.session)
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        # close() rolls back anything uncommitted and returns the connection, but
        # unlike rollback() it does not expire loaded objects, so callers may keep
        # reading the (detached) rows they fetched.
        await self.session.close()

    async def commit(self) -> None:
        await self.session.commit()

    def savepoint(self) -> AsyncSessionTransaction:
        return self.session.begin_nested()

    async def db_now(self) -> datetime:
        """Database time. All expiry decisions use this one clock, never a replica's."""
        now = await self.session.scalar(select(func.now()))
        assert now is not None
        return now
