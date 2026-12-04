from collections.abc import Iterable
from typing import Any

from httpx import AsyncClient, Response
from sqlalchemy import func, insert, select
from sqlalchemy.ext.asyncio import AsyncEngine

from app.domain.enums import NodeKind
from app.infra.db.tables import Node, Reservation, Sku, Stock, StockLedger

KM_PER_DEGREE = 111.19492664455873  # along the equator, matching haversine_km
HOME = {"lat": 0.0, "lon": 0.0}


async def seed(
    engine: AsyncEngine,
    nodes: dict[str, float],
    stock: Iterable[tuple[str, str, int, int]],
    price_minor: int = 1000,
) -> None:
    """nodes: id -> km east of HOME. stock: (sku, node, on_hand, safety_stock)."""
    stock = list(stock)
    async with engine.begin() as conn:
        await conn.execute(
            insert(Node),
            [
                {
                    "id": node_id,
                    "kind": NodeKind.STORE if node_id.startswith("S") else NodeKind.WAREHOUSE,
                    "lat": 0.0,
                    "lon": km / KM_PER_DEGREE,
                }
                for node_id, km in nodes.items()
            ],
        )
        await conn.execute(
            insert(Sku), [{"sku": s, "price_minor": price_minor} for s in {r[0] for r in stock}]
        )
        await conn.execute(
            insert(Stock),
            [
                {"sku": s, "node_id": n, "on_hand": on_hand, "safety_stock": safety}
                for s, n, on_hand, safety in stock
            ],
        )


async def reserve(
    client: AsyncClient, key: str, lines: dict[str, int], ship_to: dict[str, float] = HOME
) -> Response:
    return await client.post(
        "/reservations",
        json={"lines": [{"sku": s, "qty": q} for s, q in lines.items()], "ship_to": ship_to},
        headers={"Idempotency-Key": key},
    )


async def counters(engine: AsyncEngine) -> dict[tuple[str, str], dict[str, int]]:
    async with engine.connect() as conn:
        rows = await conn.execute(select(Stock))
        return {
            (r.sku, r.node_id): {"on_hand": r.on_hand, "reserved": r.reserved, "sold": r.sold}
            for r in rows
        }


async def ledger_totals(engine: AsyncEngine) -> dict[tuple[str, str], dict[str, int]]:
    async with engine.connect() as conn:
        rows = await conn.execute(
            select(
                StockLedger.sku,
                StockLedger.node_id,
                func.sum(StockLedger.d_reserved),
                func.sum(StockLedger.d_sold),
            ).group_by(StockLedger.sku, StockLedger.node_id)
        )
        return {(s, n): {"reserved": r, "sold": d} for s, n, r, d in rows}


async def assert_ledger_matches_counters(engine: AsyncEngine) -> None:
    """The append-only ledger must explain every counter exactly."""
    ledger = await ledger_totals(engine)
    for key, row in (await counters(engine)).items():
        expected = ledger.get(key, {"reserved": 0, "sold": 0})
        assert (row["reserved"], row["sold"]) == (expected["reserved"], expected["sold"]), key


async def reservation_count(engine: AsyncEngine) -> int:
    async with engine.connect() as conn:
        return await conn.scalar(select(func.count()).select_from(Reservation)) or 0


def body(response: Response) -> dict[str, Any]:
    return response.json()
