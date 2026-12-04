"""The schema is the last line of defence: even an unconditional UPDATE from
buggy code must not be able to oversell or eat into safety stock."""

import pytest
from sqlalchemy import update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.domain.enums import NodeKind
from app.infra.db.tables import Node, Sku, Stock


async def _seed(session: AsyncSession, *, on_hand: int, safety: int) -> None:
    session.add_all(
        [Node(id="S7", kind=NodeKind.STORE, lat=0.0, lon=0.0), Sku(sku="A", price_minor=1000)]
    )
    await session.flush()
    session.add(Stock(sku="A", node_id="S7", on_hand=on_hand, safety_stock=safety))
    await session.flush()


async def _bump(session: AsyncSession, *, reserved: int = 0, sold: int = 0) -> None:
    await session.execute(
        update(Stock)
        .where(Stock.sku == "A", Stock.node_id == "S7")
        .values(reserved=Stock.reserved + reserved, sold=Stock.sold + sold)
    )


async def _assert_rejected(session: AsyncSession, **delta: int) -> None:
    with pytest.raises(IntegrityError, match="ck_stock_"):
        async with session.begin_nested():
            await _bump(session, **delta)


async def test_units_above_safety_stock_can_be_reserved(session: AsyncSession) -> None:
    # Worked example: S7 has 3 units of A and safety stock 2, so 1 is sellable online.
    await _seed(session, on_hand=3, safety=2)
    await _bump(session, reserved=1)


async def test_reserving_into_safety_stock_is_rejected(session: AsyncSession) -> None:
    await _seed(session, on_hand=3, safety=2)
    await _assert_rejected(session, reserved=2)


async def test_reserved_plus_sold_cannot_exceed_sellable(session: AsyncSession) -> None:
    await _seed(session, on_hand=10, safety=0)
    await _bump(session, reserved=6)
    await _assert_rejected(session, sold=5)


async def test_node_below_safety_stock_sells_nothing(session: AsyncSession) -> None:
    await _seed(session, on_hand=1, safety=2)
    await _assert_rejected(session, reserved=1)


@pytest.mark.parametrize("delta", [{"reserved": -1}, {"sold": -1}])
async def test_counters_cannot_go_negative(session: AsyncSession, delta: dict[str, int]) -> None:
    await _seed(session, on_hand=5, safety=0)
    await _assert_rejected(session, **delta)
