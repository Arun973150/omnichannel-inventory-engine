"""Every allocation strategy must honour the same contract (Liskov)."""

import random

import pytest

from app.allocation.branch_and_bound import BranchAndBoundAllocator
from app.allocation.greedy import GreedyAllocator
from app.domain.errors import OutOfStock
from app.domain.ports import AllocationStrategy
from tests.unit.allocation_helpers import assert_valid, cart, node

STRATEGIES = [GreedyAllocator(), BranchAndBoundAllocator()]


@pytest.fixture(params=STRATEGIES, ids=lambda s: s.name)
def strategy(request: pytest.FixtureRequest) -> AllocationStrategy:
    return request.param


def test_ships_exactly_the_demand(strategy: AllocationStrategy) -> None:
    nodes = [node("W1", 10, A=2, B=1), node("W2", 40, A=5, B=5, C=5), node("S7", 5, C=1)]
    lines = cart(A=3, B=2, C=1)
    assert_valid(strategy.plan(lines, nodes), lines, nodes)


def test_splits_a_line_when_no_node_has_enough(strategy: AllocationStrategy) -> None:
    nodes = [node("W1", 10, A=2), node("W2", 20, A=2)]
    lines = cart(A=4)
    plan = strategy.plan(lines, nodes)
    assert_valid(plan, lines, nodes)
    assert plan.shipments == 2


def test_repeated_skus_are_merged(strategy: AllocationStrategy) -> None:
    from app.domain.models import CartLine

    nodes = [node("W1", 10, A=3)]
    lines = [CartLine("A", 1), CartLine("A", 2)]
    plan = strategy.plan(lines, nodes)
    assert_valid(plan, lines, nodes)


def test_out_of_stock_names_every_short_sku(strategy: AllocationStrategy) -> None:
    nodes = [node("W1", 10, A=1, B=5), node("W2", 20, A=1)]
    with pytest.raises(OutOfStock) as err:
        strategy.plan(cart(A=3, B=1, C=1), nodes)
    assert err.value.skus == ("A", "C")


def test_ignores_nodes_with_zero_available(strategy: AllocationStrategy) -> None:
    # Safety stock is subtracted before allocation: S7 has 3 on hand, 2 safety -> 1 available.
    nodes = [node("S7", 5, A=1), node("W1", 30, A=10)]
    lines = cart(A=2)
    plan = strategy.plan(lines, nodes)
    assert_valid(plan, lines, nodes)


def test_result_does_not_depend_on_node_order(strategy: AllocationStrategy) -> None:
    nodes = [node(f"N{i}", float(i % 4), A=i % 3, B=(i + 1) % 3, C=i % 2) for i in range(12)]
    lines = cart(A=3, B=2, C=2)
    expected = strategy.plan(lines, nodes)
    rng = random.Random(7)
    for _ in range(20):
        shuffled = nodes[:]
        rng.shuffle(shuffled)
        assert strategy.plan(lines, shuffled) == expected
