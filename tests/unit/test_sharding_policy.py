from app.infra.db.repositories import ShardState
from app.services.sharding import needs_rebalance, targets


def state(row_free: int, *shard_free: int) -> ShardState:
    return ShardState("A", "W1", row_free, shard_free)


def test_shards_get_ninety_percent_of_the_free_units_evenly() -> None:
    assert targets(state(100, 0, 0, 0, 0)) == [22, 22, 22, 22]
    assert targets(state(10, 20, 20, 20, 20)) == [20, 20, 20, 20]


def test_too_little_stock_left_collapses_back_to_the_row() -> None:
    # Fewer than 4 units per shard: one row with strict first come, first served.
    assert targets(state(10, 1, 1, 1, 1)) == [0, 0, 0, 0]
    assert needs_rebalance(state(10, 1, 1, 1, 1))
    assert not needs_rebalance(state(10, 0, 0, 0, 0))


def test_only_shards_clearly_off_target_trigger_a_rebalance() -> None:
    assert needs_rebalance(state(100, 0, 0, 0, 0))  # new shards are empty
    assert not needs_rebalance(state(10, 20, 18, 25, 20))  # close enough
    assert needs_rebalance(state(10, 20, 2, 25, 20))  # one ran low
    assert needs_rebalance(state(0, 60, 2, 2, 2))  # one hoards
