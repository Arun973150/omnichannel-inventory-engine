"""Hot-SKU sharding: more buyers of one (sku, node) at once, same guarantees."""

import asyncio

from httpx import AsyncClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.infra.db.uow import UnitOfWork
from app.services.expiry import HoldExpiryService
from app.services.sharding import HotSkuSharding
from tests.integration.helpers import (
    assert_ledger_matches_counters,
    body,
    checkout,
    counters,
    reserve,
    seed,
)


async def free_units(engine: AsyncEngine, sku: str = "A") -> tuple[int, list[int]]:
    """(free units on the row itself, free units per shard)."""
    async with engine.connect() as conn:
        row = await conn.scalar(
            text(
                "SELECT greatest(on_hand - safety_stock, 0) - reserved - sold - allotted "
                "FROM stock WHERE sku = :sku"
            ),
            {"sku": sku},
        )
        shards = await conn.scalars(
            text(
                "SELECT allotted - reserved - sold FROM stock_shards "
                "WHERE sku = :sku ORDER BY shard"
            ),
            {"sku": sku},
        )
        return row, list(shards)


async def shard_stock(client: AsyncClient, count: int, sku: str = "A", node: str = "W1") -> int:
    response = await client.put(
        f"/inventory/{sku}/{node}/shards",
        json={"count": count},
        headers={"Idempotency-Key": f"shard-{sku}-{node}-{count}"},
    )
    return response.status_code


async def test_sharding_spreads_free_units_and_keeps_totals(
    replicas: list[AsyncClient], clean_engine: AsyncEngine
) -> None:
    await seed(clean_engine, {"W1": 10}, [("A", "W1", 100, 10)])  # 90 sellable

    assert await shard_stock(replicas[0], 4) == 200

    # 90% of the 90 free units go to the shards, the rest stays on the row.
    assert await free_units(clean_engine) == (10, [20, 20, 20, 20])
    (level,) = (await replicas[1].get("/inventory/A")).json()
    assert (level["sellable"], level["reserved"], level["shards"]) == (90, 0, 4)
    # Idempotent, never shrinks, and unknown rows are a 404.
    assert await shard_stock(replicas[1], 2) == 200
    assert len((await free_units(clean_engine))[1]) == 4
    assert await shard_stock(replicas[0], 4, node="W9") == 404
    await assert_ledger_matches_counters(clean_engine)


async def test_manual_sharding_is_an_idempotent_write(
    replicas: list[AsyncClient], clean_engine: AsyncEngine
) -> None:
    await seed(clean_engine, {"W1": 10}, [("A", "W1", 100, 10)])
    path = "/inventory/A/W1/shards"

    missing = await replicas[0].put(path, json={"count": 4})
    first = await replicas[0].put(path, json={"count": 4}, headers={"Idempotency-Key": "s-1"})
    again = await replicas[1].put(path, json={"count": 4}, headers={"Idempotency-Key": "s-1"})
    other = await replicas[1].put(path, json={"count": 8}, headers={"Idempotency-Key": "s-1"})

    assert missing.status_code == 422
    assert first.status_code == again.status_code == 200
    assert first.content == again.content
    assert again.headers["Idempotent-Replayed"] == "true"
    assert other.status_code == 422
    assert other.json()["error"] == "IDEMPOTENCY_KEY_REUSED"
    assert len((await free_units(clean_engine))[1]) == 4


async def test_last_units_race_on_a_sharded_row_never_oversells(
    replicas: list[AsyncClient], clean_engine: AsyncEngine
) -> None:
    await seed(clean_engine, {"W1": 10}, [("A", "W1", 30, 0)])
    await shard_stock(replicas[0], 4)  # 4 x 6 on shards, 6 on the row

    responses = await asyncio.gather(
        *(reserve(replicas[i % 2], f"race-{i}", {"A": 1}) for i in range(80))
    )

    codes = [r.status_code for r in responses]
    assert codes.count(201) == 30
    assert codes.count(409) == 50
    assert {body(r)["error"] for r in responses if r.status_code == 409} == {"OUT_OF_STOCK"}
    assert (await counters(clean_engine))[("A", "W1")]["reserved"] == 30
    assert await free_units(clean_engine) == (0, [0, 0, 0, 0])
    await assert_ledger_matches_counters(clean_engine)


async def test_hold_bigger_than_any_shard_pulls_units_back_to_the_row(
    replicas: list[AsyncClient], clean_engine: AsyncEngine
) -> None:
    await seed(clean_engine, {"W1": 10}, [("A", "W1", 40, 0)])
    await shard_stock(replicas[0], 4)  # 4 x 9 on shards, 4 on the row

    response = await reserve(replicas[0], "big", {"A": 30})

    assert response.status_code == 201
    row, shards = await free_units(clean_engine)
    assert row + sum(shards) == 10
    await assert_ledger_matches_counters(clean_engine)


async def test_holds_are_sold_released_and_expired_where_they_were_taken(
    make_replicas, payments, sessions: async_sessionmaker[AsyncSession], clean_engine: AsyncEngine
) -> None:
    replicas = await make_replicas(2, gateway=payments.gateway, hold_ttl_seconds=3)
    await seed(clean_engine, {"W1": 10}, [("A", "W1", 50, 0)])
    await shard_stock(replicas[0], 4)

    held = await asyncio.gather(*(reserve(replicas[i % 2], f"r{i}", {"A": 1}) for i in range(10)))
    ids = [body(r)["reservation_id"] for r in held]
    async with clean_engine.connect() as conn:
        on_shards = await conn.scalar(
            text("SELECT count(*) FROM reservation_lines WHERE shard IS NOT NULL")
        )
    assert on_shards == 10

    paid = [checkout(replicas[i % 2], f"c{i}", reservation_id=ids[i]) for i in range(4)]
    assert [r.status_code for r in await asyncio.gather(*paid)] == [201] * 4
    declined = await checkout(replicas[0], "c-declined", token="tok_decline", reservation_id=ids[4])
    assert declined.status_code == 402

    await asyncio.sleep(3.1)
    sweeper = HoldExpiryService()
    expired = 0
    while handled := await sweeper.expire_due(UnitOfWork(sessions)):
        expired += handled
    assert expired == 5

    assert (await counters(clean_engine))[("A", "W1")] == {"on_hand": 50, "reserved": 0, "sold": 4}
    await assert_ledger_matches_counters(clean_engine)  # checks every shard, not just totals


async def test_worker_shards_hot_rows_and_collapses_them_when_stock_runs_low(
    replicas: list[AsyncClient],
    sessions: async_sessionmaker[AsyncSession],
    clean_engine: AsyncEngine,
) -> None:
    await seed(clean_engine, {"W1": 10}, [("A", "W1", 200, 0), ("B", "W1", 200, 0)])
    now = [0.0]
    sharding = HotSkuSharding(
        lambda: UnitOfWork(sessions), auto_shards=4, holds_per_second=5, clock=lambda: now[0]
    )
    assert await sharding.tick() == 0  # starts counting from here

    for i in range(8):
        await reserve(replicas[0], f"a{i}", {"A": 1})
    await reserve(replicas[0], "b", {"B": 1})
    now[0] = 1.0

    assert await sharding.tick() == 1  # A took 8 holds in 1 s; B only 1
    assert await free_units(clean_engine, "A") == (20, [43, 43, 43, 43])
    assert await free_units(clean_engine, "B") == (199, [])

    # Most of the stock sells: too little left to be worth splitting.
    assert (await reserve(replicas[0], "bulk", {"A": 180})).status_code == 201
    await sharding.rebalance()
    assert await free_units(clean_engine, "A") == (12, [0, 0, 0, 0])
    await assert_ledger_matches_counters(clean_engine)
