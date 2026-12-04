"""GET /stats: one view of stock, reservations and orders across replicas."""

from datetime import timedelta

from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncEngine

from app.domain.enums import OrderStatus, ReservationStatus
from app.infra.db.tables import Reservation
from tests.integration.helpers import body, checkout, reserve, seed


async def test_stats_on_an_empty_system(replicas, clean_engine: AsyncEngine) -> None:
    stats = (await replicas[0].get("/stats")).json()

    assert stats["stock"] == {
        "on_hand": 0,
        "safety_stock": 0,
        "reserved": 0,
        "sold": 0,
        "sellable": 0,
        "sharded_rows": 0,
    }
    assert stats["reservations"] == {s: 0 for s in ReservationStatus}
    assert stats["orders"] == {s: 0 for s in OrderStatus}
    assert stats["holds_overdue"] == 0


async def test_stats_follow_holds_sales_and_shards(
    clean_engine: AsyncEngine, make_replicas, payments
) -> None:
    await seed(clean_engine, {"W1": 10, "W2": 20}, [("A", "W1", 10, 2), ("A", "W2", 5, 0)])
    app1, app2 = await make_replicas(gateway=payments.gateway)
    held = body(await reserve(app1, "r1", {"A": 3}))["reservation_id"]
    assert (await checkout(app1, "c1", reservation_id=held)).status_code == 201
    assert (await reserve(app1, "r2", {"A": 4})).status_code == 201
    shard = await app1.put(
        "/inventory/A/W1/shards", json={"count": 2}, headers={"Idempotency-Key": "s1"}
    )
    assert shard.status_code == 200

    stats = (await app2.get("/stats")).json()  # any replica sees the same numbers

    assert stats["instance"] == "replica-2"
    assert stats["stock"] == {
        "on_hand": 15,
        "safety_stock": 2,
        "reserved": 4,
        "sold": 3,
        "sellable": 6,  # (10 - 2) + 5, minus 4 held and 3 sold
        "sharded_rows": 1,
    }
    assert stats["reservations"]["HELD"] == 1
    assert stats["reservations"]["CONSUMED"] == 1
    assert stats["orders"]["CONFIRMED"] == 1
    assert stats["holds_overdue"] == 0


async def test_stats_count_holds_the_sweeper_has_not_reached(
    clean_engine: AsyncEngine, replicas
) -> None:
    await seed(clean_engine, {"W1": 10}, [("A", "W1", 5, 0)])
    assert (await reserve(replicas[0], "r1", {"A": 1})).status_code == 201
    async with clean_engine.begin() as conn:
        await conn.execute(
            update(Reservation).values(expires_at=Reservation.expires_at - timedelta(hours=1))
        )

    assert (await replicas[0].get("/stats")).json()["holds_overdue"] == 1
