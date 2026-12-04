"""Helpers shared by allocation strategies."""

from collections.abc import Iterable, Mapping, Sequence
from typing import Any

from app.domain.errors import OutOfStock
from app.domain.models import Assignment, CartLine, NodeOption, Plan


def merge_demand(lines: Iterable[CartLine]) -> dict[str, int]:
    """Collapse repeated SKUs into one demand per SKU, in a stable order."""
    demand: dict[str, int] = {}
    for line in lines:
        demand[line.sku] = demand.get(line.sku, 0) + line.qty
    return dict(sorted(demand.items()))


def by_distance(nodes: Iterable[NodeOption]) -> list[NodeOption]:
    """Nearest first; node id breaks ties so results never depend on input order."""
    return sorted(nodes, key=lambda n: (n.distance_km, n.node_id))


def ensure_feasible(demand: Mapping[str, int], nodes: Sequence[NodeOption]) -> None:
    short = [
        sku for sku, qty in demand.items() if sum(n.available.get(sku, 0) for n in nodes) < qty
    ]
    if short:
        raise OutOfStock(short)


def fill_nearest(demand: Mapping[str, int], nodes: Sequence[NodeOption]) -> list[Assignment]:
    """Take each SKU from the nearest of the given nodes first."""
    assignments: list[Assignment] = []
    ordered = by_distance(nodes)
    for sku, qty in demand.items():
        remaining = qty
        for node in ordered:
            take = min(remaining, node.available.get(sku, 0))
            if take > 0:
                assignments.append(Assignment(node.node_id, sku, take))
                remaining -= take
            if remaining == 0:
                break
        if remaining:
            raise OutOfStock([sku])
    return assignments


def build_plan(
    assignments: Sequence[Assignment],
    nodes: Sequence[NodeOption],
    explanation: Mapping[str, Any],
) -> Plan:
    used = {a.node_id for a in assignments}
    ordered = [n for n in by_distance(nodes) if n.node_id in used]
    return Plan(
        assignments=tuple(sorted(assignments, key=lambda a: (a.node_id, a.sku))),
        node_ids=tuple(n.node_id for n in ordered),
        total_distance_km=round(sum(n.distance_km for n in ordered), 3),
        distances_km={n.node_id: n.distance_km for n in ordered},
        explanation=explanation,
    )


def describe(plan: Plan, nodes_by_id: Mapping[str, NodeOption]) -> list[dict[str, Any]]:
    """Per-node summary used in explanations."""
    return [
        {
            "node": node_id,
            "distance_km": nodes_by_id[node_id].distance_km,
            "lines": {a.sku: a.qty for a in plan.assignments if a.node_id == node_id},
        }
        for node_id in plan.node_ids
    ]
