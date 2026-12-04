"""Measure what hot-SKU sharding buys: one product, one warehouse, many buyers.

Every reservation below wants the same (sku, node), the worst case for row
locking. Each scenario runs once with sharding off and once with the row split
into N shards, from fresh data, and ends with the stock invariants checked.

  transaction  Several client processes run the real reservation transaction
               (plan, hold, write the reservation, commit) straight against
               Postgres. This is the app tier scaled out until the one row lock
               is the only shared limit, which is the case sharding is for.
  end_to_end   HTTP through nginx to the 2 replicas. On a laptop the replicas'
               CPU runs out first, so this shows how much of the gain survives
               there.

    uv run python -m harness.bench_hot_sku --shards 8

The replicas are restarted between runs (HOT_SKU_SHARDS=0 turns automatic
sharding off for the baseline), so this takes a few minutes.
"""

import argparse
import asyncio
import json
import os
import statistics
import subprocess
import time
import uuid
from concurrent.futures import ProcessPoolExecutor
from datetime import timedelta
from multiprocessing import Manager
from threading import Barrier

import httpx
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from app.allocation.branch_and_bound import BranchAndBoundAllocator
from app.domain.errors import DomainError
from app.domain.models import CartLine
from app.infra.db.session import create_engine, create_session_factory
from app.infra.db.tables import Base
from app.infra.db.uow import UnitOfWork
from app.services.reservations import ReservationService, ReserveCommand
from harness.common import API_URL, DATABASE_URL

SKU, NODE = "HOT-1", "WH-HOT"
SHIP_TO = {"lat": 19.1, "lon": 72.9}
RETRYABLE = {502, 503, 504}


def restart_replicas(shards: int) -> None:
    env = {**os.environ, "HOT_SKU_SHARDS": str(shards)}
    subprocess.run(
        ["docker", "compose", "up", "-d", "--wait", "app1", "app2", "nginx"],
        env=env,
        check=True,
        capture_output=True,
    )


async def seed(units: int, shards: int) -> None:
    engine = create_async_engine(DATABASE_URL)
    for attempt in range(5):  # the replicas' workers may hold locks: retry a deadlock
        try:
            await _reset(engine, units)
            break
        except DBAPIError:
            if attempt == 4:
                raise
            await asyncio.sleep(0.5)
    await engine.dispose()
    if shards:
        async with httpx.AsyncClient(base_url=API_URL, timeout=30) as client:
            response = await client.put(
                f"/inventory/{SKU}/{NODE}/shards",
                json={"count": shards},
                headers={"Idempotency-Key": f"bench-shards-{uuid.uuid4()}"},
            )
            response.raise_for_status()


async def _reset(engine: AsyncEngine, units: int) -> None:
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


async def verify(successes: int, units: int, unknown: int = 0) -> dict:
    """The same promises as harness.invariants, for the one hot row.

    `unknown` requests got no answer: each may or may not hold a unit.
    """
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
        "ok": reserved == ledger == lines
        and successes <= reserved <= successes + unknown
        and sold == 0
        and allotment_gap == 0
        and reserved <= units,
    }


async def deadlocks() -> int:
    """Deadlocks Postgres has broken in this database so far."""
    await asyncio.sleep(1.5)  # backends flush their stats about once a second
    engine = create_async_engine(DATABASE_URL)
    async with engine.connect() as conn:
        count = await conn.scalar(
            text("SELECT deadlocks FROM pg_stat_database WHERE datname = current_database()")
        )
    await engine.dispose()
    return count


def with_deadlocks(result: dict, before: int, after: int) -> dict:
    result["deadlocks"] = after - before
    result["invariants"]["ok"] = result["invariants"]["ok"] and after == before
    return result


def summary(holds: int, elapsed: float, latencies: list[float]) -> dict:
    q = statistics.quantiles(latencies, n=100, method="inclusive")
    return {
        "holds_per_s": round(holds / elapsed, 1),
        "p50_ms": round(q[49], 1),
        "p95_ms": round(q[94], 1),
    }


# -- transaction level ------------------------------------------------------


Outcome = tuple[int, int, list[float]]  # holds, failures, latencies in ms


def _client_process(tasks: int, start: Barrier, seconds: float) -> Outcome:
    return asyncio.run(_client(tasks, start, seconds))


async def _client(tasks: int, start: Barrier, seconds: float) -> Outcome:
    engine = create_engine(DATABASE_URL, pool_size=tasks)
    sessions = create_session_factory(engine)
    service = ReservationService(BranchAndBoundAllocator(), timedelta(minutes=5))
    command = ReserveCommand((CartLine(SKU, 1),), SHIP_TO["lat"], SHIP_TO["lon"])
    latencies: list[float] = []
    failed = 0
    await _open_pool(engine, tasks)
    start.wait()  # every process is connected: all start the clock together
    stop_at = time.time() + seconds

    async def loop() -> None:
        nonlocal failed
        while time.time() < stop_at:
            started = time.perf_counter()
            try:
                async with UnitOfWork(sessions) as uow:
                    await service.reserve(uow, command)
                    await uow.commit()
            except (DomainError, DBAPIError, OSError):
                failed += 1
                continue
            latencies.append((time.perf_counter() - started) * 1000)

    await asyncio.gather(*(loop() for _ in range(tasks)))
    await engine.dispose()
    return len(latencies), failed, latencies


async def _open_pool(engine: AsyncEngine, size: int) -> None:
    """Open the whole pool before the clock starts, retrying failed connects:
    Docker Desktop's port proxy resets the odd new connection under load."""
    connections = []
    while len(connections) < size:
        try:
            connections.append(await engine.connect())
        except (DBAPIError, OSError):
            await asyncio.sleep(0.2)
    for connection in connections:
        await connection.close()


async def run_transactions(shards: int, args: argparse.Namespace) -> dict:
    units = 10_000_000  # never runs out: we measure contention, not stock-outs
    await seed(units, shards)
    before = await deadlocks()
    with Manager() as manager, ProcessPoolExecutor(args.procs) as pool:
        start = manager.Barrier(args.procs)
        jobs = [
            pool.submit(_client_process, args.tasks, start, args.seconds) for _ in range(args.procs)
        ]
        results = [job.result() for job in jobs]
    holds = sum(r[0] for r in results)
    result = summary(holds, args.seconds, [ms for r in results for ms in r[2]])
    result["failed"] = sum(r[1] for r in results)
    result["invariants"] = await verify(holds, units)
    return with_deadlocks(result, before, await deadlocks())


# -- end to end -------------------------------------------------------------


async def hammer(requests: int, concurrency: int) -> dict:
    gate = asyncio.Semaphore(concurrency)
    latencies: list[float] = []
    codes: dict[int | str, int] = {}
    limits = httpx.Limits(max_connections=concurrency, max_keepalive_connections=concurrency)
    async with httpx.AsyncClient(base_url=API_URL, limits=limits, timeout=60) as client:

        async def one() -> None:
            payload = {"lines": [{"sku": SKU, "qty": 1}], "ship_to": SHIP_TO}
            headers = {"Idempotency-Key": str(uuid.uuid4())}
            async with gate:
                started = time.perf_counter()
                for attempt in range(3):  # like a real client: retry with the same key
                    try:
                        response = await client.post("/reservations", json=payload, headers=headers)
                        outcome: int | str = response.status_code
                        if response.status_code not in RETRYABLE:
                            break
                    except httpx.HTTPError as error:
                        outcome = type(error).__name__
                    await asyncio.sleep(0.2 * (attempt + 1))
                latencies.append((time.perf_counter() - started) * 1000)
                codes[outcome] = codes.get(outcome, 0) + 1

        started = time.perf_counter()
        await asyncio.gather(*(one() for _ in range(requests)))
        elapsed = time.perf_counter() - started
    result = summary(codes.get(201, 0), elapsed, latencies)
    result["status"] = codes
    return result


async def run_http(shards: int, args: argparse.Namespace) -> dict:
    units = args.requests + 500
    await seed(units, shards)
    await hammer(min(200, args.requests), args.concurrency)  # warm up pools and caches
    await seed(units, shards)
    before = await deadlocks()
    result = await hammer(args.requests, args.concurrency)
    unknown = sum(n for code, n in result["status"].items() if code not in (201, 409))
    result["invariants"] = await verify(result["status"].get(201, 0), units, unknown)
    return with_deadlocks(result, before, await deadlocks())


def compare(baseline: dict, sharded: dict, shards: int) -> dict:
    speedup = sharded["holds_per_s"] / max(baseline["holds_per_s"], 0.1)
    return {"one_row": baseline, f"{shards}_shards": sharded, "speedup": round(speedup, 2)}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--shards", type=int, default=8)
    parser.add_argument("--procs", type=int, default=4, help="transaction level: processes")
    parser.add_argument("--tasks", type=int, default=32, help="transaction level: per process")
    parser.add_argument("--seconds", type=float, default=15, help="transaction level: duration")
    parser.add_argument("--requests", type=int, default=2000, help="end to end: requests")
    parser.add_argument("--concurrency", type=int, default=200, help="end to end: in flight")
    args = parser.parse_args()

    restart_replicas(0)
    tx_base = asyncio.run(run_transactions(0, args))
    http_base = asyncio.run(run_http(0, args))
    restart_replicas(args.shards)
    tx_sharded = asyncio.run(run_transactions(args.shards, args))
    http_sharded = asyncio.run(run_http(args.shards, args))

    report = {
        "transaction": compare(tx_base, tx_sharded, args.shards),
        "end_to_end": compare(http_base, http_sharded, args.shards),
    }
    print(json.dumps(report, indent=2))
    runs = (tx_base, tx_sharded, http_base, http_sharded)
    raise SystemExit(0 if all(r["invariants"]["ok"] for r in runs) else 1)


if __name__ == "__main__":
    main()
