import asyncio

from httpx import AsyncClient
from sqlalchemy.ext.asyncio import AsyncEngine

from tests.integration.helpers import (
    HOME,
    body,
    counters,
    reservation_count,
    reserve,
    seed,
)


async def test_replay_returns_identical_bytes_and_holds_once(
    replicas: list[AsyncClient], clean_engine: AsyncEngine
) -> None:
    await seed(clean_engine, {"W1": 10}, [("A", "W1", 10, 0)])

    first = await reserve(replicas[0], "k-77", {"A": 3})
    replay = await reserve(replicas[1], "k-77", {"A": 3})

    assert replay.status_code == first.status_code == 201
    assert replay.content == first.content
    assert replay.headers["Idempotent-Replayed"] == "true"
    assert await reservation_count(clean_engine) == 1
    assert (await counters(clean_engine))[("A", "W1")]["reserved"] == 3


async def test_concurrent_duplicates_hold_once(
    replicas: list[AsyncClient], clean_engine: AsyncEngine
) -> None:
    await seed(clean_engine, {"W1": 10}, [("A", "W1", 10, 0)])

    responses = await asyncio.gather(
        *(reserve(replicas[i % 2], "same-key", {"A": 2}) for i in range(20))
    )

    assert {r.status_code for r in responses} == {201}
    assert len({r.content for r in responses}) == 1
    assert await reservation_count(clean_engine) == 1
    assert (await counters(clean_engine))[("A", "W1")]["reserved"] == 2


async def test_key_reused_with_different_body_is_rejected(
    replicas: list[AsyncClient], clean_engine: AsyncEngine
) -> None:
    await seed(clean_engine, {"W1": 10}, [("A", "W1", 10, 0)])
    await reserve(replicas[0], "k-1", {"A": 1})

    response = await reserve(replicas[1], "k-1", {"A": 2})

    assert response.status_code == 422
    assert body(response)["error"] == "IDEMPOTENCY_KEY_REUSED"
    assert (await counters(clean_engine))[("A", "W1")]["reserved"] == 1


async def test_failed_attempt_is_replayed_not_retried(
    replicas: list[AsyncClient], clean_engine: AsyncEngine
) -> None:
    await seed(clean_engine, {"W1": 10}, [("A", "W1", 1, 0)])

    first = await reserve(replicas[0], "k-oos", {"A": 2})
    replay = await reserve(replicas[1], "k-oos", {"A": 2})

    assert first.status_code == replay.status_code == 409
    assert replay.content == first.content
    assert body(first)["details"] == {"skus": ["A"]}
    assert await reservation_count(clean_engine) == 0
    assert (await counters(clean_engine))[("A", "W1")]["reserved"] == 0


async def test_unknown_sku_is_rejected(
    replicas: list[AsyncClient], clean_engine: AsyncEngine
) -> None:
    await seed(clean_engine, {"W1": 10}, [("A", "W1", 5, 0)])

    response = await reserve(replicas[0], "k-u", {"A": 1, "NOPE": 1})

    assert response.status_code == 422
    assert body(response)["error"] == "UNKNOWN_SKU"
    assert (await counters(clean_engine))[("A", "W1")]["reserved"] == 0


async def test_missing_idempotency_key_is_rejected(replicas: list[AsyncClient]) -> None:
    response = await replicas[0].post(
        "/reservations", json={"lines": [{"sku": "A", "qty": 1}], "ship_to": HOME}
    )
    assert response.status_code == 422
