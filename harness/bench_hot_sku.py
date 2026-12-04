"""Measure what hot-SKU sharding buys: one product, one warehouse, many buyers.

Every reservation below wants the same (sku, node), the worst case for row
locking. The run is done twice against the real stack (2 replicas behind
nginx): once with sharding off, once with the row split into N shards. Each
run starts from fresh data and ends with the stock invariants checked.

    uv run python -m harness.bench_hot_sku --requests 2000 --concurrency 200 --shards 8

The replicas are restarted between runs (HOT_SKU_SHARDS=0 turns the sharding
worker off for the baseline), so this takes a couple of minutes.
"""

import argparse
import asyncio
import json
import os
import statistics
import subprocess
import time
import uuid

import httpx
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from app.infra.db.tables import Base
from harness.common import API_URL, DATABASE_URL

SKU, NODE = "HOT-1", "WH-HOT"
SHIP_TO = {"lat": 19.1, "lon": 72.9}


def restart_replicas(shards: int) -> None:
    env = {**os.environ, "HOT_SKU_SHARDS": str(shards)}
    subprocess.run(
        ["docker", "compose", "up", "-d", "--wait", "app1", "app2", "nginx"],
        env=env,
        check=True,
        capture_output=True,
    )


async def seed(units: int) -> None:
    engine = create_async_engine(DATABASE_URL)
    tables = ", ".join(t.name for t in Base.metadata.sorted_tables)
    async with engine.begin() as conn:
        await conn.execute(text(f"TRUNCATE {tables} RESTART IDENTITY CASCADE"))
        await conn.execute(
            text("INSERT INTO nodes VALUES (:id, 'WAREHOUSE', 19.07, 72.87)"), {"id": NODE}
        )
        await conn.execute(text("INSERT INTO skus VALUES (:sku, 49900)"), {"sku": SKU})
        await conn.execute(
            text("INSERT INTO stock (sku, node_id, on_hand) VALUES (:sku, :node, :units)"),
            {"sku": SKU, "node": NODE, "units": units},
        )
    await engine.dispose()


async def verify(successes: int, units: int) -> dict:
    """The same promises as harness.invariants, for the one hot row."""
    engine = create_async_engine(DATABASE_URL)
    async with engine.connect() as conn:
        row = (
            await conn.execute(
                text(
                    """
                    SELECT s.reserved + coalesce(sum(h.reserved), 0),
                           s.sold + coalesce(sum(h.sold), 0),
                           s.allotted - coalesce(sum(h.allotted), 0),
                           count(h.shard)
                    FROM stock s LEFT JOIN stock_shards h USING (sku, node_id)
                    GROUP BY s.sku, s.node_id, s.reserved, s.sold, s.allotted"""
                )
            )
        ).one()
        ledger = await conn.scalar(text("SELECT coalesce(sum(d_reserved), 0) FROM stock_ledger"))
        lines = await conn.scalar(text("SELECT coalesce(sum(qty), 0) FROM reservation_lines"))
    await engine.dispose()
    reserved, sold, allotment_gap, shards = row
    return {
        "shards": shards,
        "reserved": reserved,
        "ok": reserved == successes == ledger == lines
        and sold == 0
        and allotment_gap == 0
        and reserved <= units,
    }


async def hammer(requests: int, concurrency: int) -> dict:
    gate = asyncio.Semaphore(concurrency)
    latencies: list[float] = []
    codes: dict[int, int] = {}
    limits = httpx.Limits(max_connections=concurrency, max_keepalive_connections=concurrency)
    async with httpx.AsyncClient(base_url=API_URL, limits=limits, timeout=60) as client:

        async def one() -> None:
            payload = {"lines": [{"sku": SKU, "qty": 1}], "ship_to": SHIP_TO}
            headers = {"Idempotency-Key": str(uuid.uuid4())}
            async with gate:
                started = time.perf_counter()
                try:
                    status = await client.post("/reservations", json=payload, headers=headers)
                    code = status.status_code
                except httpx.HTTPError:
                    code = -1
                latencies.append((time.perf_counter() - started) * 1000)
                codes[code] = codes.get(code, 0) + 1

        started = time.perf_counter()
        await asyncio.gather(*(one() for _ in range(requests)))
        elapsed = time.perf_counter() - started
    q = statistics.quantiles(latencies, n=100, method="inclusive")
    return {
        "holds_per_s": round(codes.get(201, 0) / elapsed, 1),
        "p50_ms": round(q[49], 1),
        "p95_ms": round(q[94], 1),
        "status": codes,
    }


async def run(shards: int, args: argparse.Namespace) -> dict:
    units = args.requests + 500  # never runs out: we measure contention, not stock-outs
    await seed(units)
    if shards:
        async with httpx.AsyncClient(base_url=API_URL, timeout=30) as client:
            response = await client.put(f"/inventory/{SKU}/{NODE}/shards", json={"count": shards})
            response.raise_for_status()
    await hammer(min(200, args.requests), args.concurrency)  # warm up pools and caches
    await seed(units)
    if shards:
        async with httpx.AsyncClient(base_url=API_URL, timeout=30) as client:
            await client.put(f"/inventory/{SKU}/{NODE}/shards", json={"count": shards})
    result = await hammer(args.requests, args.concurrency)
    result["invariants"] = await verify(result["status"].get(201, 0), units)
    return result


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--requests", type=int, default=2000)
    parser.add_argument("--concurrency", type=int, default=200)
    parser.add_argument("--shards", type=int, default=8)
    args = parser.parse_args()

    restart_replicas(0)
    baseline = asyncio.run(run(0, args))
    restart_replicas(args.shards)
    sharded = asyncio.run(run(args.shards, args))
    report = {
        "one_row": baseline,
        f"{args.shards}_shards": sharded,
        "speedup": round(sharded["holds_per_s"] / max(baseline["holds_per_s"], 0.1), 2),
    }
    print(json.dumps(report, indent=2))
    ok = baseline["invariants"]["ok"] and sharded["invariants"]["ok"]
    raise SystemExit(0 if ok else 1)


if __name__ == "__main__":
    main()
