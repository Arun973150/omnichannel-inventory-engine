"""Seed a scarce catalogue: 5 warehouses, 200 stores, 50 SKUs, ~1,200 units.

It also clears the mock payment provider, so a run starts with no charges.

Stock is deliberately thin so that load runs fight over the last units, and
stores keep safety stock that online orders must never touch.

    uv run python -m harness.datagen [--seed 42]
"""

import argparse
import asyncio
import json
import random
from pathlib import Path

import httpx
from sqlalchemy import insert, text
from sqlalchemy.ext.asyncio import create_async_engine

from app.domain.enums import NodeKind
from app.infra.db.tables import Base, Node, Sku, Stock
from harness.common import (
    CITIES,
    DATABASE_URL,
    INITIAL_SNAPSHOT,
    PAYMENTS_URL,
    WAREHOUSE_CITIES,
    near,
)

STORES = 200
SKUS = 50


def generate(seed: int) -> tuple[list[dict], list[dict], list[dict]]:
    rng = random.Random(seed)
    nodes = []
    for city in WAREHOUSE_CITIES:
        lat, lon = near(rng, city, 0.05)
        nodes.append(
            {"id": f"WH-{city[:3].upper()}", "kind": NodeKind.WAREHOUSE, "lat": lat, "lon": lon}
        )
    for i in range(STORES):
        lat, lon = near(rng, rng.choice(list(CITIES)))
        nodes.append({"id": f"ST-{i:03d}", "kind": NodeKind.STORE, "lat": lat, "lon": lon})

    skus = [
        {"sku": f"SKU-{i:03d}", "price_minor": rng.randrange(499, 9999, 100)} for i in range(SKUS)
    ]
    stock = []
    warehouses = [n["id"] for n in nodes if n["kind"] == NodeKind.WAREHOUSE]
    stores = [n["id"] for n in nodes if n["kind"] == NodeKind.STORE]
    for sku in skus:
        for wh in rng.sample(warehouses, rng.randint(1, 3)):
            stock.append(
                {"sku": sku["sku"], "node_id": wh, "on_hand": rng.randint(3, 9), "safety_stock": 0}
            )
        for st in rng.sample(stores, rng.randint(3, 8)):
            on_hand = rng.randint(1, 4)
            stock.append(
                {
                    "sku": sku["sku"],
                    "node_id": st,
                    "on_hand": on_hand,
                    "safety_stock": rng.randint(0, 1),
                }
            )
    return nodes, skus, stock


async def main(seed: int) -> list[dict]:
    nodes, skus, stock = generate(seed)
    engine = create_async_engine(DATABASE_URL)
    tables = ", ".join(t.name for t in Base.metadata.sorted_tables)
    async with engine.begin() as conn:
        await conn.execute(text(f"TRUNCATE {tables} RESTART IDENTITY CASCADE"))
        await conn.execute(insert(Node), nodes)
        await conn.execute(insert(Sku), skus)
        await conn.execute(insert(Stock), stock)
    await engine.dispose()
    # The provider keeps charges across restarts; old ones would fail money_matches.
    async with httpx.AsyncClient(base_url=PAYMENTS_URL) as client:
        (await client.post("/admin/reset")).raise_for_status()
    sellable = sum(max(s["on_hand"] - s["safety_stock"], 0) for s in stock)
    print(
        json.dumps(
            {
                "nodes": len(nodes),
                "skus": len(skus),
                "stock_rows": len(stock),
                "units_on_hand": sum(s["on_hand"] for s in stock),
                "units_sellable_online": sellable,
            }
        )
    )
    return stock


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--seed", type=int, default=42)
    stock = asyncio.run(main(parser.parse_args().seed))
    # Initial units per row, for the conservation check in harness.invariants.
    snapshot = Path(INITIAL_SNAPSHOT)
    snapshot.parent.mkdir(parents=True, exist_ok=True)
    snapshot.write_text(json.dumps({f"{s['sku']}@{s['node_id']}": s["on_hand"] for s in stock}))
