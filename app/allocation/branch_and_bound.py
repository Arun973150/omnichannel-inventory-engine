"""Exact fulfilment-node selection by branch and bound.

Objective, in order: fewest shipments (nodes), then shortest total distance,
then lowest node ids as a deterministic tie-break.

A node set is feasible when, for every SKU, its summed availability covers the
demand. The search:

* branches on the uncovered SKU with the fewest candidate nodes, because any
  feasible plan must contain one of them (most-constrained first);
* starts from the baseline (greedy) plan as the incumbent, so the result is
  never worse than greedy;
* prunes with a lower bound on extra nodes (for each uncovered SKU, how many
  of the largest remaining nodes are needed) and on extra distance (the
  nearest node that stocks the branching SKU);
* skips node sets it has already visited.

Worst case is O(C(n, k)) for n candidate nodes and k shipments. It is bounded
by `max_expansions` and a wall-clock budget; when either is hit the best plan
found so far is returned and flagged `optimal: false`.
"""

import time
from collections.abc import Mapping, Sequence
from dataclasses import replace

from app.allocation.base import build_plan, fill_nearest, merge_demand
from app.allocation.explain import explain
from app.allocation.greedy import GreedyAllocator
from app.domain.models import CartLine, NodeOption, Plan
from app.domain.ports import AllocationStrategy

# (shipments, total metres, sorted node ids): smaller is better.
Key = tuple[int, int, tuple[str, ...]]


class _BudgetExceeded(Exception):
    pass


class BranchAndBoundAllocator:
    name = "branch_and_bound"

    def __init__(
        self,
        *,
        max_expansions: int = 100_000,
        budget_ms: float = 50.0,
        baseline: AllocationStrategy | None = None,
    ) -> None:
        self._max_expansions = max_expansions
        self._budget_s = budget_ms / 1000
        self._baseline = baseline or GreedyAllocator()

    def plan(self, lines: Sequence[CartLine], nodes: Sequence[NodeOption]) -> Plan:
        demand = merge_demand(lines)
        baseline = self._baseline.plan(lines, nodes)  # raises OutOfStock if infeasible

        search = _Search(demand, nodes, self._max_expansions, self._budget_s)
        best_ids, optimal = search.run(baseline.node_ids)

        nodes_by_id = {n.node_id: n for n in nodes}
        chosen = [nodes_by_id[i] for i in best_ids]
        plan = build_plan(fill_nearest(demand, chosen), chosen, {})
        return replace(
            plan,
            explanation=explain(
                plan,
                baseline,
                demand,
                nodes_by_id,
                strategy=self.name,
                optimal=optimal,
                candidates=search.candidates,
                expansions=search.expansions,
            ),
        )


class _Search:
    def __init__(
        self,
        demand: Mapping[str, int],
        nodes: Sequence[NodeOption],
        max_expansions: int,
        budget_s: float,
    ) -> None:
        self._demand = dict(demand)
        # Capacity is capped at demand: extra units never help cover a line.
        self._caps: dict[str, dict[str, int]] = {}
        self._metres: dict[str, int] = {}
        for node in nodes:
            cap = {
                sku: min(qty, node.available.get(sku, 0))
                for sku, qty in demand.items()
                if node.available.get(sku, 0) > 0
            }
            if cap:
                self._caps[node.node_id] = cap
                self._metres[node.node_id] = round(node.distance_km * 1000)
        self._by_sku = {
            sku: sorted(
                (node_id for node_id, cap in self._caps.items() if sku in cap),
                key=lambda node_id: (self._metres[node_id], node_id),
            )
            for sku in demand
        }
        self._max_expansions = max_expansions
        self._deadline = time.perf_counter() + budget_s
        self._seen: set[frozenset[str]] = set()
        self._best: Key = (0, 0, ())
        self.candidates = len(self._caps)
        self.expansions = 0

    def run(self, incumbent: Sequence[str]) -> tuple[tuple[str, ...], bool]:
        self._best = self._key(incumbent)
        try:
            self._dfs(frozenset(), self._demand, 0)
            optimal = True
        except _BudgetExceeded:
            optimal = False
        ids = sorted(self._best[2], key=lambda node_id: (self._metres[node_id], node_id))
        return tuple(ids), optimal

    def _key(self, node_ids: Sequence[str]) -> Key:
        return (len(node_ids), sum(self._metres[i] for i in node_ids), tuple(sorted(node_ids)))

    def _tick(self) -> None:
        self.expansions += 1
        if self.expansions > self._max_expansions:
            raise _BudgetExceeded
        if self.expansions % 64 == 0 and time.perf_counter() > self._deadline:
            raise _BudgetExceeded

    def _dfs(self, chosen: frozenset[str], need: Mapping[str, int], metres: int) -> None:
        self._tick()
        uncovered = [sku for sku, qty in need.items() if qty > 0]
        if not uncovered:
            key = (len(chosen), metres, tuple(sorted(chosen)))
            self._best = min(self._best, key)
            return

        extra_nodes = self._min_extra_nodes(chosen, need, uncovered)
        if extra_nodes is None:
            return

        branch_sku = min(
            uncovered,
            key=lambda sku: (sum(1 for i in self._by_sku[sku] if i not in chosen), sku),
        )
        options = [i for i in self._by_sku[branch_sku] if i not in chosen]
        optimistic = (len(chosen) + extra_nodes, metres + self._metres[options[0]])
        if optimistic > self._best[:2]:
            return

        for node_id in options:  # nearest first
            nxt = chosen | {node_id}
            nxt_metres = metres + self._metres[node_id]
            if (len(nxt), nxt_metres) > self._best[:2]:
                break  # every later option is farther
            if nxt in self._seen:
                continue
            self._seen.add(nxt)
            cap = self._caps[node_id]
            self._dfs(
                nxt,
                {sku: max(0, qty - cap.get(sku, 0)) for sku, qty in need.items()},
                nxt_metres,
            )

    def _min_extra_nodes(
        self, chosen: frozenset[str], need: Mapping[str, int], uncovered: Sequence[str]
    ) -> int | None:
        """Lower bound on nodes still needed; None if some SKU can no longer be covered."""
        bound = 0
        for sku in uncovered:
            caps = sorted(
                (self._caps[i][sku] for i in self._by_sku[sku] if i not in chosen), reverse=True
            )
            covered = 0
            for count, cap in enumerate(caps, start=1):
                covered += cap
                if covered >= need[sku]:
                    bound = max(bound, count)
                    break
            else:
                return None
        return bound
