import asyncio
import uuid
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient, Response
from sqlalchemy import func, insert, select, text
from sqlalchemy.ext.asyncio import AsyncEngine

from app.domain.enums import NodeKind, OrderStatus
from app.domain.order_status import TERMINAL
from app.infra.db.tables import Node, Order, Reservation, Sku, Stock, StockLedger
from app.infra.payment_http import HttpPaymentGateway


class Replica(AsyncClient):
    """A test client bound to one app instance, with access to its services."""

    def __init__(self, app: FastAPI) -> None:
        super().__init__(transport=ASGITransport(app=app), base_url="http://test")
        self.app = app


@dataclass(frozen=True, slots=True)
class Payments:
    client: AsyncClient  # talks to the mock provider directly
    gateway: HttpPaymentGateway  # what the app uses

    async def ledger(self) -> dict[str, Any]:
        return (await self.client.get("/ledger")).json()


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


# A (sku, node) total is its row plus all of its shards.
TOTALS = text(
    """
    SELECT s.sku, s.node_id, s.on_hand,
           s.reserved + coalesce(sum(h.reserved), 0) AS reserved,
           s.sold + coalesce(sum(h.sold), 0) AS sold
    FROM stock s LEFT JOIN stock_shards h USING (sku, node_id)
    GROUP BY s.sku, s.node_id
    """
)


async def counters(engine: AsyncEngine) -> dict[tuple[str, str], dict[str, int]]:
    async with engine.connect() as conn:
        rows = await conn.execute(TOTALS)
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


# Rows (and shards, shard -1 = the row) whose counters the ledger does not explain.
LEDGER_DRIFT = text(
    """
    SELECT count(*) FROM (
        SELECT sku, node_id, -1 AS shard, reserved, sold FROM stock
        UNION ALL SELECT sku, node_id, shard, reserved, sold FROM stock_shards
    ) c
    FULL JOIN (
        SELECT sku, node_id, coalesce(shard, -1) AS shard, sum(d_reserved) r, sum(d_sold) d
        FROM stock_ledger GROUP BY 1, 2, 3
    ) l USING (sku, node_id, shard)
    WHERE coalesce(c.reserved, 0) <> coalesce(l.r, 0) OR coalesce(c.sold, 0) <> coalesce(l.d, 0)
    """
)
# Rows whose `allotted` is not exactly what their shards were given.
ALLOTMENT_DRIFT = text(
    """
    SELECT count(*) FROM stock s
    WHERE s.allotted <> (SELECT coalesce(sum(h.allotted), 0) FROM stock_shards h
                         WHERE h.sku = s.sku AND h.node_id = s.node_id)
    """
)


async def assert_ledger_matches_counters(engine: AsyncEngine) -> None:
    """The append-only ledger must explain every counter exactly, shard by shard."""
    ledger = await ledger_totals(engine)
    for key, row in (await counters(engine)).items():
        expected = ledger.get(key, {"reserved": 0, "sold": 0})
        assert (row["reserved"], row["sold"]) == (expected["reserved"], expected["sold"]), key
    async with engine.connect() as conn:
        assert await conn.scalar(LEDGER_DRIFT) == 0
        assert await conn.scalar(ALLOTMENT_DRIFT) == 0


async def reservation_count(engine: AsyncEngine) -> int:
    async with engine.connect() as conn:
        return await conn.scalar(select(func.count()).select_from(Reservation)) or 0


def body(response: Response) -> dict[str, Any]:
    return response.json()


async def checkout(
    client: AsyncClient, key: str, *, token: str = "tok_ok", **payload: Any
) -> Response:
    return await client.post(
        "/checkout", json={"payment_token": token, **payload}, headers={"Idempotency-Key": key}
    )


async def order_status(engine: AsyncEngine, order_id: str | uuid.UUID) -> OrderStatus:
    async with engine.connect() as conn:
        return await conn.scalar(select(Order.status).where(Order.id == uuid.UUID(str(order_id))))


async def drive_recovery(
    replica: Replica, engine: AsyncEngine, order_id: str | uuid.UUID, timeout_s: float = 5.0
) -> OrderStatus:
    """Run one replica's recovery worker by hand until the order is finished."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_s
    while (status := await order_status(engine, order_id)) not in TERMINAL:
        assert loop.time() < deadline, f"order {order_id} stuck in {status}"
        await replica.app.state.saga_recovery.resume_due()
        await asyncio.sleep(0.02)
    return status
