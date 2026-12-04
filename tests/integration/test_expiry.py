import asyncio
from collections.abc import Awaitable, Callable

from httpx import AsyncClient
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.domain.enums import LedgerReason
from app.infra.db.tables import ReservationLine, StockLedger
from app.infra.db.uow import UnitOfWork
from app.services.expiry import HoldExpiryService
from tests.integration.helpers import assert_ledger_matches_counters, body, counters, reserve, seed

MakeReplicas = Callable[..., Awaitable[list[AsyncClient]]]


async def _reserved(engine: AsyncEngine) -> int:
    return sum(row["reserved"] for row in (await counters(engine)).values())


async def test_expired_hold_returns_to_stock_without_any_api_call(
    make_replicas: MakeReplicas, clean_engine: AsyncEngine
) -> None:
    # Worked example, compressed: 10 available, reserve 3, shopper leaves.
    replicas = await make_replicas(
        hold_ttl_seconds=1, workers_enabled=True, sweep_interval_seconds=0.2
    )
    await seed(clean_engine, {"W1": 10}, [("A", "W1", 10, 0)])

    response = await reserve(replicas[0], "k-1", {"A": 3})
    assert await _reserved(clean_engine) == 3

    for _ in range(50):
        if await _reserved(clean_engine) == 0:
            break
        await asyncio.sleep(0.1)

    assert await _reserved(clean_engine) == 0
    view = (await replicas[1].get(f"/reservations/{body(response)['reservation_id']}")).json()
    assert view["status"] == "EXPIRED"
    await assert_ledger_matches_counters(clean_engine)


async def test_sweepers_on_two_replicas_never_release_twice(
    make_replicas: MakeReplicas,
    clean_engine: AsyncEngine,
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    replicas = await make_replicas(hold_ttl_seconds=1)
    await seed(
        clean_engine,
        {"W1": 10, "W2": 20, "S1": 5},
        [(sku, node, 50, 0) for sku in "ABC" for node in ("W1", "W2", "S1")],
    )
    for i in range(30):
        lines = {"A": 1 + i % 3, "B": 1} if i % 2 else {"C": 2, "A": 1}
        assert (await reserve(replicas[i % 2], f"k-{i}", lines)).status_code == 201
    await asyncio.sleep(1.2)

    sweeper = HoldExpiryService(batch_size=7)

    async def sweep_until_idle() -> int:
        total = 0
        while handled := await sweeper.expire_due(UnitOfWork(sessions)):
            total += handled
        return total

    swept = await asyncio.gather(*(sweep_until_idle() for _ in range(4)))

    assert sum(swept) == 30
    assert await _reserved(clean_engine) == 0
    async with clean_engine.connect() as conn:
        expire_rows = await conn.scalar(
            select(func.count())
            .select_from(StockLedger)
            .where(StockLedger.reason == LedgerReason.EXPIRE)
        )
        hold_lines = await conn.scalar(select(func.count()).select_from(ReservationLine))
    assert expire_rows == hold_lines
    await assert_ledger_matches_counters(clean_engine)


async def test_live_holds_are_left_alone(
    replicas: list[AsyncClient],
    clean_engine: AsyncEngine,
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    await seed(clean_engine, {"W1": 10}, [("A", "W1", 10, 0)])
    await reserve(replicas[0], "k-1", {"A": 4})

    assert await HoldExpiryService().expire_due(UnitOfWork(sessions)) == 0
    assert await _reserved(clean_engine) == 4
