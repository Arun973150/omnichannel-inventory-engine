"""Our allocator vs the greedy nearest-first baseline on realistic stock.

Orders of 2-5 SKUs, delivered anywhere in the country, served from 5
warehouses and 400 stores holding patchy stock. Reports how often each splits
an order, total shipments, distance, and our planning latency.

    uv run python -m harness.bench_allocation --orders 1000
"""

import argparse
import json
import random
import statistics
import time

from app.allocation.branch_and_bound import BranchAndBoundAllocator
from app.allocation.greedy import GreedyAllocator
from app.domain.geo import haversine_km
from app.domain.models import CartLine, NodeOption
from harness.common import CITIES, WAREHOUSE_CITIES, near, random_address


def build_network(rng: random.Random, skus: list[str]) -> list[tuple[str, float, float, dict]]:
    network = []
    for city in WAREHOUSE_CITIES:
        lat, lon = near(rng, city, 0.05)
        network.append(
            (f"WH-{city[:3]}", lat, lon, {s: rng.randint(0, 6) for s in skus if rng.random() < 0.6})
        )
    for i in range(400):
        lat, lon = near(rng, rng.choice(list(CITIES)))
        network.append(
            (f"ST-{i:03d}", lat, lon, {s: rng.randint(1, 3) for s in skus if rng.random() < 0.08})
        )
    return network


def main(args: argparse.Namespace) -> dict:
    rng = random.Random(args.seed)
    skus = [f"SKU-{i:03d}" for i in range(60)]
    network = build_network(rng, skus)
    greedy, ours = GreedyAllocator(), BranchAndBoundAllocator(budget_ms=args.budget_ms)
    totals = {name: {"split": 0, "shipments": 0, "km": 0.0} for name in ("greedy", "ours")}
    latencies, optimal, planned = [], 0, 0

    for _ in range(args.orders):
        address = random_address(rng)
        lines = [CartLine(s, rng.randint(1, 2)) for s in rng.sample(skus, rng.randint(2, 5))]
        nodes = [
            NodeOption(node_id, haversine_km(address["lat"], address["lon"], lat, lon), stock)
            for node_id, lat, lon, stock in network
            if any(stock.get(line.sku) for line in lines)
        ]
        try:
            baseline = greedy.plan(lines, nodes)
        except Exception:
            continue  # not feasible at all; neither strategy can ship it
        started = time.perf_counter()
        plan = ours.plan(lines, nodes)
        latencies.append((time.perf_counter() - started) * 1000)
        planned += 1
        optimal += bool(plan.explanation.get("optimal"))
        for name, p in (("greedy", baseline), ("ours", plan)):
            totals[name]["split"] += p.shipments > 1
            totals[name]["shipments"] += p.shipments
            totals[name]["km"] += p.total_distance_km

    q = statistics.quantiles(latencies, n=100, method="inclusive")
    return {
        "orders_planned": planned,
        **{
            name: {
                "split_rate_pct": round(100 * t["split"] / planned, 1),
                "avg_shipments": round(t["shipments"] / planned, 2),
                "avg_km_from_nodes": round(t["km"] / planned, 1),
            }
            for name, t in totals.items()
        },
        "proved_optimal_pct": round(100 * optimal / planned, 1),
        "ours_latency_ms": {
            "p50": round(q[49], 2),
            "p95": round(q[94], 2),
            "max": round(max(latencies), 2),
        },
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--orders", type=int, default=1000)
    parser.add_argument("--budget-ms", type=float, default=50.0)
    parser.add_argument("--seed", type=int, default=11)
    print(json.dumps(main(parser.parse_args()), indent=2))
