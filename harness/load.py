"""Hammer the API through the load balancer, then replay keys to prove idempotency.

Most clients buy in one call (`POST /checkout` with lines); some only reserve and
walk away, leaving holds for the expiry worker. Demand is skewed so a handful of
SKUs are fought over. Clients behave like real ones: on a dropped connection or a
5xx from the balancer they retry with the *same* key and body.

    uv run python -m harness.load --orders 5000 --concurrency 200
"""

import argparse
import asyncio
import json
import random
import statistics
import sys
import time
import uuid
from collections import Counter
from dataclasses import dataclass, field

import httpx
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from harness.common import API_URL, DATABASE_URL, random_address

RETRYABLE = {502, 503, 504}


async def created_rows(database_url: str) -> tuple[int, int]:
    """Orders and reservations that exist; a replay must not add any."""
    engine = create_async_engine(database_url)
    try:
        async with engine.connect() as conn:
            orders = await conn.scalar(text("SELECT count(*) FROM orders"))
            holds = await conn.scalar(text("SELECT count(*) FROM reservations"))
    finally:
        await engine.dispose()
    return orders, holds


@dataclass
class Call:
    key: str
    path: str
    payload: dict
    status: int = 0
    content: bytes = b""
    latency_ms: float = 0.0
    attempts: int = 0


@dataclass
class Stats:
    calls: list[Call] = field(default_factory=list)


def make_cart(rng: random.Random, skus: list[str], weights: list[float]) -> list[dict]:
    chosen = set(rng.choices(skus, weights=weights, k=rng.randint(1, 3)))
    return [{"sku": s, "qty": rng.randint(1, 2)} for s in sorted(chosen)]


async def send(client: httpx.AsyncClient, call: Call, max_attempts: int = 8) -> Call:
    started = time.perf_counter()
    delay = 0.2
    for attempt in range(1, max_attempts + 1):
        call.attempts = attempt
        try:
            response = await client.post(
                call.path, json=call.payload, headers={"Idempotency-Key": call.key}
            )
        except httpx.HTTPError:
            response = None
        in_progress = (
            response is not None
            and response.status_code == 409
            and (b"REQUEST_IN_PROGRESS" in response.content)
        )
        if response is not None and response.status_code not in RETRYABLE and not in_progress:
            call.status, call.content = response.status_code, response.content
            break
        await asyncio.sleep(delay)
        delay = min(delay * 2, 2.0)
    else:
        call.status = -1
    call.latency_ms = (time.perf_counter() - started) * 1000
    return call


def percentile(values: list[float], q: float) -> float:
    if not values:
        return 0.0
    return round(statistics.quantiles(values, n=100, method="inclusive")[q - 1], 1)


async def main(args: argparse.Namespace) -> dict:
    rng = random.Random(args.seed)
    skus = [f"SKU-{i:03d}" for i in range(50)]
    weights = [1 / (i + 1) ** 0.9 for i in range(50)]  # Zipf-like: a few hot SKUs
    calls = []
    for _ in range(args.orders):
        lines, ship_to = make_cart(rng, skus, weights), random_address(rng)
        if rng.random() < args.abandon_rate:
            calls.append(
                Call(str(uuid.uuid4()), "/reservations", {"lines": lines, "ship_to": ship_to})
            )
        else:
            payload = {"lines": lines, "ship_to": ship_to}
            if rng.random() < 0.05:
                payload["payment_token"] = rng.choice(
                    ["tok_timeout_charged", "tok_timeout_lost", "tok_timeout_late"]
                )
            calls.append(Call(str(uuid.uuid4()), "/checkout", payload))

    limits = httpx.Limits(
        max_connections=args.concurrency, max_keepalive_connections=args.concurrency
    )
    gate = asyncio.Semaphore(args.concurrency)
    async with httpx.AsyncClient(base_url=args.api, limits=limits, timeout=30) as client:

        async def run(call: Call) -> Call:
            async with gate:
                return await send(client, call)

        started = time.perf_counter()
        done = await asyncio.gather(*(run(c) for c in calls))
        elapsed = time.perf_counter() - started

        # Idempotency proof: replay finished keys, expect the identical bytes back.
        finished = [c for c in done if c.status > 0]
        sample = rng.sample(finished, min(args.replays, len(finished)))
        replay_mismatch = 0
        before = await created_rows(args.database_url)
        for original in sample:
            again = await send(client, Call(original.key, original.path, original.payload))
            if (again.status, again.content) != (original.status, original.content):
                replay_mismatch += 1
                print(
                    f"replay differs for {original.key}: {original.status} -> {again.status}",
                    file=sys.stderr,
                )
        after = await created_rows(args.database_url)

    report: dict = {
        "elapsed_s": round(elapsed, 1),
        "requests": len(done),
        "throughput_rps": round(len(done) / elapsed, 1),
    }
    for path in ("/checkout", "/reservations"):
        group = [c for c in done if c.path == path]
        latencies = [c.latency_ms for c in group]
        statuses: Counter = Counter()
        for c in group:
            label = str(c.status)
            if c.status in (201, 202, 402) and path == "/checkout":
                label += " " + json.loads(c.content)["status"]
            elif c.status == 409:
                label += " " + json.loads(c.content)["error"]
            statuses[label] += 1
        report[path] = {
            "count": len(group),
            "status": dict(sorted(statuses.items())),
            "retried": sum(c.attempts > 1 for c in group),
            "latency_ms": {
                "p50": percentile(latencies, 50),
                "p95": percentile(latencies, 95),
                "p99": percentile(latencies, 99),
                "max": round(max(latencies, default=0), 1),
            },
        }
    report["replays"] = {
        "checked": len(sample),
        "mismatched": replay_mismatch,
        "new_orders": after[0] - before[0],
        "new_reservations": after[1] - before[1],
    }
    report["gave_up"] = sum(c.status == -1 for c in done)
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--api", default=API_URL)
    parser.add_argument("--database-url", default=DATABASE_URL)
    parser.add_argument("--orders", type=int, default=5000)
    parser.add_argument("--concurrency", type=int, default=200)
    parser.add_argument("--abandon-rate", type=float, default=0.1)
    parser.add_argument("--replays", type=int, default=500)
    parser.add_argument("--seed", type=int, default=1)
    result = asyncio.run(main(parser.parse_args()))
    print(json.dumps(result, indent=2))
    replays = result["replays"]
    broken = replays["mismatched"] or replays["new_orders"] or replays["new_reservations"]
    raise SystemExit(1 if broken or result["gave_up"] else 0)
