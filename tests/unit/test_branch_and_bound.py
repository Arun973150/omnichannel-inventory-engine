from hypothesis import given, settings
from hypothesis import strategies as st

from app.allocation.base import merge_demand
from app.allocation.branch_and_bound import BranchAndBoundAllocator
from app.allocation.greedy import GreedyAllocator
from app.domain.errors import OutOfStock
from app.domain.models import CartLine, NodeOption
from tests.unit.allocation_helpers import assert_valid, brute_force_key, cart, node

bnb = BranchAndBoundAllocator()
greedy = GreedyAllocator()


def test_fewest_shipments_beats_nearest_node() -> None:
    # Worked example: greedy uses W1 + S7 (2 shipments); one shipment from W2 is right.
    nodes = [node("W1", 10, A=1, B=1), node("S7", 5, C=1), node("W2", 40, A=1, B=1, C=1)]
    lines = cart(A=1, B=1, C=1)

    assert greedy.plan(lines, nodes).node_ids == ("S7", "W1")
    plan = bnb.plan(lines, nodes)
    assert plan.node_ids == ("W2",)
    assert plan.explanation["baseline"]["shipments"] == 2
    assert plan.explanation["optimal"] is True


def test_safety_stock_pushes_order_to_another_node() -> None:
    # S7 has 3 on hand and safety 2, so only 1 is available; 2 units must come from W1.
    nodes = [node("S7", 5, A=1), node("W1", 30, A=10)]
    plan = bnb.plan(cart(A=2), nodes)
    assert plan.node_ids == ("W1",)


def test_distance_breaks_ties_on_shipments() -> None:
    nodes = [node("FAR", 50, A=1, B=1), node("NEAR", 20, A=1, B=1)]
    assert bnb.plan(cart(A=1, B=1), nodes).node_ids == ("NEAR",)


def test_node_id_breaks_exact_ties() -> None:
    nodes = [node("W9", 10, A=1), node("W2", 10, A=1)]
    assert bnb.plan(cart(A=1), nodes).node_ids == ("W2",)


def test_explanation_lists_nearer_nodes_it_skipped() -> None:
    nodes = [node("W1", 10, A=1, B=1), node("S7", 5, C=1), node("W2", 40, A=1, B=1, C=1)]
    skipped = bnb.plan(cart(A=1, B=1, C=1), nodes).explanation["skipped_nearer_nodes"]
    assert [s["node"] for s in skipped] == ["S7", "W1"]
    assert skipped[1]["stocks"] == ["A", "B"]


def test_budget_exhaustion_falls_back_to_a_valid_plan() -> None:
    nodes = [node(f"N{i:02}", float(i), **{s: 1 for s in "ABCDEF"[i % 3 :]}) for i in range(40)]
    lines = cart(A=3, B=3, C=3, D=3, E=3, F=3)
    capped = BranchAndBoundAllocator(max_expansions=5)

    plan = capped.plan(lines, nodes)

    assert_valid(plan, lines, nodes)
    assert plan.explanation["optimal"] is False
    assert plan.shipments <= greedy.plan(lines, nodes).shipments


SKUS = ["A", "B", "C", "D"]

nodes_st = st.lists(
    st.builds(
        lambda i, km, stock: NodeOption(f"N{i}", float(km), stock),
        st.integers(0, 99),
        st.integers(1, 60),
        st.dictionaries(st.sampled_from(SKUS), st.integers(0, 4), max_size=4),
    ),
    min_size=1,
    max_size=7,
    unique_by=lambda n: n.node_id,
)
lines_st = st.dictionaries(st.sampled_from(SKUS), st.integers(1, 5), min_size=1, max_size=4).map(
    lambda d: [CartLine(s, q) for s, q in d.items()]
)


@settings(max_examples=500, deadline=None)
@given(nodes=nodes_st, lines=lines_st)
def test_matches_brute_force_and_never_loses_to_greedy(
    nodes: list[NodeOption], lines: list[CartLine]
) -> None:
    expected = brute_force_key(merge_demand(lines), nodes)
    if expected is None:
        for strategy in (bnb, greedy):
            try:
                strategy.plan(lines, nodes)
            except OutOfStock:
                continue
            raise AssertionError(f"{strategy.name} planned an infeasible order")
        return

    plan = bnb.plan(lines, nodes)
    assert_valid(plan, lines, nodes)
    metres = sum(round(n.distance_km * 1000) for n in nodes if n.node_id in plan.node_ids)
    assert (plan.shipments, metres, tuple(sorted(plan.node_ids))) == expected

    baseline = greedy.plan(lines, nodes)
    assert (plan.shipments, plan.total_distance_km) <= (
        baseline.shipments,
        baseline.total_distance_km,
    )
