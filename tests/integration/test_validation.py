import pytest
from httpx import AsyncClient
from sqlalchemy.ext.asyncio import AsyncEngine

from tests.integration.helpers import reservation_count, seed

LINE = '{"sku": "A", "qty": 1}'
SHIP = '{"lat": 0, "lon": 0}'


@pytest.mark.parametrize(
    "raw",
    [
        '{"lines": [{"sku": "A\u0000", "qty": 1}], "ship_to": ' + SHIP + "}",
        '{"lines": [{"sku": "A\n", "qty": 1}], "ship_to": ' + SHIP + "}",
        '{"lines": [{"sku": "A", "qty": "1"}], "ship_to": ' + SHIP + "}",
        '{"lines": [' + LINE + '], "ship_to": {"lat": NaN, "lon": 0}}',
        '{"lines": [' + LINE + '], "ship_to": {"lat": Infinity, "lon": 0}}',
        '{"lines": [' + LINE + '], "ship_to": {"lat": 1e999, "lon": 0}}',
    ],
)
async def test_bad_input_is_a_422_not_a_crash(
    replicas: list[AsyncClient], clean_engine: AsyncEngine, raw: str
) -> None:
    await seed(clean_engine, {"W1": 10}, [("A", "W1", 5, 0)])

    response = await replicas[0].post(
        "/reservations",
        content=raw,
        headers={"Idempotency-Key": "k", "Content-Type": "application/json"},
    )

    assert response.status_code == 422
    assert response.json()["error"] == "INVALID_REQUEST"
    assert response.json()["details"]["errors"]
    assert await reservation_count(clean_engine) == 0


async def test_payment_token_with_nul_is_rejected(replicas: list[AsyncClient]) -> None:
    response = await replicas[0].post(
        "/checkout",
        content='{"lines": [' + LINE + '], "ship_to": ' + SHIP + ', "payment_token": "t\u0000"}',
        headers={"Idempotency-Key": "k", "Content-Type": "application/json"},
    )

    assert response.status_code == 422


async def test_inventory_path_with_nul_is_rejected(replicas: list[AsyncClient]) -> None:
    assert (await replicas[0].get("/inventory/A%00")).status_code == 422
    put = await replicas[0].put("/inventory/A%00/W1/shards", json={"count": 2})
    assert put.status_code == 422
