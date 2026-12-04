import asyncio
import random

from httpx import AsyncClient
from sqlalchemy.ext.asyncio import AsyncEngine

from tests.integration.helpers import (
    assert_ledger_matches_counters,
    body,
    counters,
    reserve,
    seed,
)


async def test_hold_moves_units_from_sellable_to_reserved(
    replicas: list[AsyncClient], clean_engine: AsyncEngine
) -> None:
    # Worked example: W1 has 10 of A; a cart reserves 3 -> 7 available, 3 reserved.
    await seed(clean_engine, {"W1": 10}, [("A", "W1", 10, 0)])

    response = await reserve(replicas[0], "k-1", {"A": 3})

    assert response.status_code == 201
    assert body(response)["status"] == "HELD"
    assert body(response)["shipments"] == [{"node": "W1", "distance_km": 10.0, "lines": {"A": 3}}]
    levels = (await replicas[1].get("/inventory/A")).json()
    assert levels == [
        {
            "node": "W1",
            "on_hand": 10,
            "safety_stock": 0,
            "reserved": 3,
            "sold": 0,
            "sellable": 7,
            "shards": 0,
        }
    ]
    await assert_ledger_matches_counters(clean_engine)


async def test_last_unit_race_across_replicas(
    replicas: list[AsyncClient], clean_engine: AsyncEngine
) -> None:
    await seed(clean_engine, {"W1": 10}, [("B", "W1", 1, 0)])

    responses = await asyncio.gather(
        *(reserve(replicas[i % 2], f"race-{i}", {"B": 1}) for i in range(40))
    )

    codes = sorted(r.status_code for r in responses)
    assert codes.count(201) == 1
    assert codes.count(409) == 39
    assert {body(r)["error"] for r in responses if r.status_code == 409} == {"OUT_OF_STOCK"}
    assert (await counters(clean_engine))[("B", "W1")]["reserved"] == 1
    await assert_ledger_matches_counters(clean_engine)


async def test_flash_sale_never_oversells(
    replicas: list[AsyncClient], clean_engine: AsyncEngine
) -> None:
    # Sellable online: W1 5-1=4, W2 4, S1 3-2=1  -> 9 units in total.
    await seed(
        clean_engine,
        {"W1": 10, "W2": 20, "S1": 5},
        [("A", "W1", 5, 1), ("A", "W2", 4, 0), ("A", "S1", 3, 2)],
    )
    rng = random.Random(42)
    wanted = [rng.choice([1, 1, 2]) for _ in range(80)]

    responses = await asyncio.gather(
        *(reserve(replicas[i % 2], f"flash-{i}", {"A": q}) for i, q in enumerate(wanted))
    )

    granted = sum(q for q, r in zip(wanted, responses, strict=True) if r.status_code == 201)
    assert {r.status_code for r in responses} <= {201, 409}
    rows = await counters(clean_engine)
    assert sum(r["reserved"] for r in rows.values()) == granted
    assert granted in (8, 9)  # 8 only if the last free unit could not fit a 2-unit cart
    assert rows[("A", "W1")]["reserved"] <= 4
    assert rows[("A", "W2")]["reserved"] <= 4
    assert rows[("A", "S1")]["reserved"] <= 1
    await assert_ledger_matches_counters(clean_engine)


async def test_fewest_shipments_beats_nearest_node(
    replicas: list[AsyncClient], clean_engine: AsyncEngine
) -> None:
    await seed(
        clean_engine,
        {"W1": 10, "S7": 5, "W2": 40},
        [
            ("A", "W1", 5, 0),
            ("B", "W1", 5, 0),
            ("C", "S7", 5, 0),
            ("A", "W2", 5, 0),
            ("B", "W2", 5, 0),
            ("C", "W2", 5, 0),
        ],
    )

    response = await reserve(replicas[0], "k-ship", {"A": 1, "B": 1, "C": 1})

    assert [s["node"] for s in body(response)["shipments"]] == ["W2"]
    why = (
        await replicas[1].get(f"/reservations/{body(response)['reservation_id']}/explain")
    ).json()
    assert why["baseline"]["shipments"] == 2
    assert [s["node"] for s in why["skipped_nearer_nodes"]] == ["S7", "W1"]


async def test_safety_stock_sends_order_elsewhere(
    replicas: list[AsyncClient], clean_engine: AsyncEngine
) -> None:
    # S7 has 3 units of A with safety stock 2: only 1 sellable online.
    await seed(clean_engine, {"S7": 5, "W1": 30}, [("A", "S7", 3, 2), ("A", "W1", 10, 0)])

    response = await reserve(replicas[0], "k-safety", {"A": 2})

    assert [s["node"] for s in body(response)["shipments"]] == ["W1"]
    assert (await counters(clean_engine))[("A", "S7")]["reserved"] == 0
