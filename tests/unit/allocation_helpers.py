from collections.abc import Mapping, Sequence
from itertools import combinations

from app.domain.models import CartLine, NodeOption, Plan


def node(node_id: str, km: float, **stock: int) -> NodeOption:
    return NodeOption(node_id=node_id, distance_km=km, available=stock)


def cart(**qty: int) -> list[CartLine]:
    return [CartLine(sku, q) for sku, q in qty.items()]


def assert_valid(plan: Plan, lines: Sequence[CartLine], nodes: Sequence[NodeOption]) -> None:
    """A plan must ship exactly the demand and never take more than a node has."""
    demand: dict[str, int] = {}
    for line in lines:
        demand[line.sku] = demand.get(line.sku, 0) + line.qty
    by_id = {n.node_id: n for n in nodes}

    shipped: dict[str, int] = {}
    for a in plan.assignments:
        assert a.qty > 0
        assert a.qty <= by_id[a.node_id].available.get(a.sku, 0)
        shipped[a.sku] = shipped.get(a.sku, 0) + a.qty
    assert shipped == demand

    used = {a.node_id for a in plan.assignments}
    assert set(plan.node_ids) == used
    assert len(plan.node_ids) == len(used)
    assert plan.total_distance_km == round(sum(by_id[i].distance_km for i in used), 3)


def brute_force_key(
    demand: Mapping[str, int], nodes: Sequence[NodeOption]
) -> tuple[int, int, tuple[str, ...]] | None:
    """Reference answer: check every node subset, smallest first."""
    for size in range(1, len(nodes) + 1):
        best = None
        for subset in combinations(nodes, size):
            if all(sum(n.available.get(s, 0) for n in subset) >= q for s, q in demand.items()):
                key = (
                    size,
                    sum(round(n.distance_km * 1000) for n in subset),
                    tuple(sorted(n.node_id for n in subset)),
                )
                best = key if best is None else min(best, key)
        if best is not None:
            return best
    return None
