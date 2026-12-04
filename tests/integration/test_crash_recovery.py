"""Kill the checkout at every step; another replica must finish it correctly.

SimulatedCrash is a BaseException, so it tears through the request like a
process death: nothing after the crash point runs, open transactions roll
back. The docker chaos run repeats this with a real `kill -9`.
"""

import asyncio
import random

import pytest
from sqlalchemy import text

from app.domain.enums import OrderStatus
from app.domain.order_status import TERMINAL
from app.faults import CRASH_POINTS, Faults, SimulatedCrash
from tests.integration.helpers import (
    HOME,
    assert_ledger_matches_counters,
    body,
    checkout,
    counters,
    drive_recovery,
)
from tests.integration.helpers import seed as seed_nodes

NODES = {"W1": 10.0, "W2": 50.0, "S1": 3.0}

# Without a charge on record, recovery must refuse the order; with one, ship it.
EXPECTED = {
    "after_checkout_start": OrderStatus.PAYMENT_FAILED,
    "after_charge": OrderStatus.CONFIRMED,
    "after_paid": OrderStatus.CONFIRMED,
}


async def only_order_id(engine) -> str:
    async with engine.connect() as conn:
        return str(await conn.scalar(text("SELECT id FROM orders")))


async def assert_money_matches_orders(engine, payments) -> None:
    """Every captured charge belongs to a confirmed order and vice versa."""
    charged = {
        key for key, c in (await payments.ledger())["charges"].items() if c["status"] == "succeeded"
    }
    async with engine.connect() as conn:
        rows = await conn.execute(text("SELECT id, status FROM orders"))
        confirmed = {str(i) for i, status in rows if status == OrderStatus.CONFIRMED}
    assert charged == confirmed


@pytest.mark.parametrize("point", CRASH_POINTS)
async def test_crash_at_each_step_is_recovered(point, clean_engine, make_replicas, payments):
    await seed_nodes(clean_engine, NODES, [("A", "W1", 5, 0)])
    (crashing,) = await make_replicas(1, gateway=payments.gateway, faults=Faults({point}, "raise"))
    (survivor,) = await make_replicas(1, gateway=payments.gateway)

    with pytest.raises(SimulatedCrash):
        await checkout(crashing, "c1", lines=[{"sku": "A", "qty": 2}], ship_to=HOME)
    order_id = await only_order_id(clean_engine)

    assert await drive_recovery(survivor, clean_engine, order_id) == EXPECTED[point]

    sold = 2 if EXPECTED[point] == OrderStatus.CONFIRMED else 0
    assert (await counters(clean_engine))[("A", "W1")] == {
        "on_hand": 5,
        "reserved": 0,
        "sold": sold,
    }
    await assert_ledger_matches_counters(clean_engine)
    await assert_money_matches_orders(clean_engine, payments)

    # The client's retry gets the answer recorded for its key, never a second order.
    retry = await checkout(survivor, "c1", lines=[{"sku": "A", "qty": 2}], ship_to=HOME)
    assert retry.status_code in (201, 202, 402)
    assert body(retry)["order_id"] == order_id
    status = (await survivor.get(f"/orders/{order_id}")).json()["status"]
    assert status == EXPECTED[point]


async def test_decline_seen_only_by_the_dead_owner_is_recovered(
    clean_engine, make_replicas, payments
):
    await seed_nodes(clean_engine, NODES, [("A", "W1", 5, 0)])
    (crashing,) = await make_replicas(
        1, gateway=payments.gateway, faults=Faults({"after_charge"}, "raise")
    )
    (survivor,) = await make_replicas(1, gateway=payments.gateway)

    with pytest.raises(SimulatedCrash):
        await checkout(
            crashing, "c1", token="tok_decline", lines=[{"sku": "A", "qty": 1}], ship_to=HOME
        )
    order_id = await only_order_id(clean_engine)

    assert await drive_recovery(survivor, clean_engine, order_id) == OrderStatus.PAYMENT_DECLINED
    assert (await counters(clean_engine))[("A", "W1")]["reserved"] == 0


async def test_crash_storm_with_competing_recoverers(clean_engine, make_replicas, payments):
    """Many checkouts, most owners die at random steps, two replicas race to recover.

    Afterwards: every order is final, nothing is still held, every unit sold has
    exactly one captured charge behind it, and the ledger explains every counter.
    """
    rng = random.Random(7)
    await seed_nodes(
        clean_engine,
        NODES,
        [("A", "W1", 20, 0), ("A", "S1", 5, 2), ("B", "W2", 15, 0), ("B", "S1", 4, 0)],
    )
    crashers = [
        (await make_replicas(1, gateway=payments.gateway, faults=Faults({p}, "raise")))[0]
        for p in CRASH_POINTS
    ]
    healthy = await make_replicas(2, gateway=payments.gateway)
    tokens = ["tok_ok"] * 6 + ["tok_decline", "tok_timeout_charged", "tok_timeout_lost"]

    async def one(i: int):
        client = rng.choice(crashers + healthy)
        lines = [
            {"sku": s, "qty": rng.randint(1, 3)} for s in rng.sample(["A", "B"], rng.randint(1, 2))
        ]
        try:
            return await checkout(
                client, f"k{i}", token=rng.choice(tokens), lines=lines, ship_to=HOME
            )
        except SimulatedCrash:
            return None

    await asyncio.gather(*(one(i) for i in range(60)))

    async def recover(replica) -> None:
        for _ in range(400):
            await replica.app.state.saga_recovery.resume_due()
            await asyncio.sleep(0.02)
            async with clean_engine.connect() as conn:
                statuses = (await conn.scalars(text("SELECT status FROM orders"))).all()
            if all(s in TERMINAL for s in statuses):
                return
        raise AssertionError("orders left unfinished")

    await asyncio.gather(*(recover(r) for r in healthy))

    stock = await counters(clean_engine)
    assert all(row["reserved"] == 0 for row in stock.values()), stock
    async with clean_engine.connect() as conn:
        shipped = await conn.scalar(text("SELECT coalesce(sum(qty), 0) FROM shipment_lines"))
        confirmed_twice = await conn.scalar(
            text(
                "SELECT count(*) FROM (SELECT order_id FROM order_events "
                "WHERE to_status = 'CONFIRMED' GROUP BY order_id HAVING count(*) > 1) d"
            )
        )
    assert shipped == sum(row["sold"] for row in stock.values())
    assert confirmed_twice == 0
    await assert_ledger_matches_counters(clean_engine)
    await assert_money_matches_orders(clean_engine, payments)
