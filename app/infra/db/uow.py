from datetime import datetime
from types import TracebackType
from typing import Self

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, AsyncSessionTransaction, async_sessionmaker

from app.infra.db.repositories import (
    IdempotencyRepository,
    ReservationRepository,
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

    def __init__(self, sessions: async_sessionmaker[AsyncSession]) -> None:
        self._sessions = sessions

    async def __aenter__(self) -> Self:
        self.session = self._sessions()
        self.stock = StockRepository(self.session)
        self.reservations = ReservationRepository(self.session)
        self.idempotency = IdempotencyRepository(self.session)
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        try:
            await self.session.rollback()
        finally:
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
