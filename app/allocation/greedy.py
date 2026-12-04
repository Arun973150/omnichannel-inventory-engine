from collections.abc import Sequence

from app.allocation.base import build_plan, ensure_feasible, fill_nearest, merge_demand
from app.domain.models import CartLine, NodeOption, Plan


class GreedyAllocator:
    """Baseline: every line ships from its nearest node with stock.

    Fast, but blind to the order as a whole, so it often splits shipments.
    """

    name = "greedy"

    def plan(self, lines: Sequence[CartLine], nodes: Sequence[NodeOption]) -> Plan:
        demand = merge_demand(lines)
        ensure_feasible(demand, nodes)
        return build_plan(fill_nearest(demand, nodes), nodes, {"strategy": self.name})
