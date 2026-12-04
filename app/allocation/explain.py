"""Builds the "why this node" report stored with every reservation."""

from collections.abc import Mapping
from typing import Any

from app.allocation.base import by_distance, describe
from app.domain.models import NodeOption, Plan

MAX_SKIPPED = 10


def explain(
    plan: Plan,
    baseline: Plan,
    demand: Mapping[str, int],
    nodes_by_id: Mapping[str, NodeOption],
    *,
    strategy: str,
    optimal: bool,
    candidates: int,
    expansions: int,
) -> dict[str, Any]:
    chosen = set(plan.node_ids)
    farthest = max(nodes_by_id[i].distance_km for i in plan.node_ids)
    reason = (
        "a plan using it needs more shipments or more distance"
        if optimal
        else ("not reached within the search budget")
    )
    skipped = [
        {
            "node": node.node_id,
            "distance_km": node.distance_km,
            "stocks": sorted(s for s in demand if node.available.get(s, 0) > 0),
            "reason": reason,
        }
        for node in by_distance(nodes_by_id.values())
        if node.node_id not in chosen
        and node.distance_km <= farthest
        and any(node.available.get(s, 0) > 0 for s in demand)
    ][:MAX_SKIPPED]

    return {
        "strategy": strategy,
        "optimal": optimal,
        "objective": ["fewest_shipments", "shortest_total_distance", "lowest_node_id"],
        "search": {"candidate_nodes": candidates, "expansions": expansions},
        "shipments": plan.shipments,
        "total_distance_km": plan.total_distance_km,
        "nodes": describe(plan, nodes_by_id),
        "baseline": {
            "strategy": baseline.explanation.get("strategy", "baseline"),
            "shipments": baseline.shipments,
            "total_distance_km": baseline.total_distance_km,
            "nodes": list(baseline.node_ids),
        },
        "skipped_nearer_nodes": skipped,
    }
