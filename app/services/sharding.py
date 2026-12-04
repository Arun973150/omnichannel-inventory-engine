"""Hot-SKU sharding: split a contended (sku, node) row so its buyers stop queueing.

Every hold on a (sku, node) updates one row, so its buyers take turns on one
row lock: one popular product at one warehouse caps the whole system's rate.
Sharding hands most of that row's free units to N shard rows. A hold takes any
shard nobody has locked (SKIP LOCKED), so N buyers proceed at once.

The free units have to be kept spread out, or the shards run dry one by one.
A worker on every replica watches the ledger for rows taking many holds,
shards them, and tops shards up from the parent row. When stock runs low, it
pulls everything back to the parent row, so the last units behave exactly as
they do without shards (one row, strict first come, first served).
"""

import math
import time
from collections.abc import Callable

from app.infra.db.repositories import ShardState
from app.infra.db.uow import UnitOfWork

# Share of a sharded row's free units given to its shards; the rest stays on
# the row so large holds that fit no single shard can still be served there.
SPREAD = 0.9
# Below this many free units per shard, sharding gains nothing: collapse.
MIN_PER_SHARD = 4
MAX_SHARDS = 64


def targets(state: ShardState) -> list[int]:
    """How many free units each shard should hold."""
    n = len(state.shard_free)
    pool = state.row_free + sum(state.shard_free)
    per = math.floor(pool * SPREAD) // n if pool >= n * MIN_PER_SHARD else 0
    return [per] * n


def needs_rebalance(state: ShardState) -> bool:
    """Only touch a row when a shard is clearly off target: rebalancing locks it."""
    per = targets(state)[0]
    return any(free < per // 2 or free > 2 * per for free in state.shard_free)


class HotSkuSharding:
    def __init__(
        self,
        uow: Callable[[], UnitOfWork],
        *,
        auto_shards: int,
        holds_per_second: float,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        """auto_shards: shards for a row found hot (0 turns detection off)."""
        self._uow = uow
        self._auto_shards = auto_shards
        self._holds_per_second = holds_per_second
        self._clock = clock
        self._cursor: int | None = None
        self._last_tick = clock()

    async def shard(self, sku: str, node_id: str, count: int) -> bool:
        """Split the row into `count` shards (never fewer than it has). False if no such row."""
        async with self._uow() as uow:
            if not await uow.stock.add_shards(sku, node_id, min(count, MAX_SHARDS)):
                return False
            await uow.commit()
        await self.rebalance()
        return True

    async def tick(self) -> int:
        """One worker pass: shard newly hot rows, then rebalance. Returns rows sharded."""
        sharded = await self._shard_hot_rows() if self._auto_shards else 0
        await self.rebalance()
        return sharded

    async def rebalance(self) -> int:
        async with self._uow() as uow:
            states = [s for s in await uow.stock.shard_states() if needs_rebalance(s)]
        moved = 0
        for state in states:  # one short transaction per row
            async with self._uow() as uow:
                if await uow.stock.rebalance(state.sku, state.node_id, targets(state)):
                    await uow.commit()
                    moved += 1
        return moved

    async def _shard_hot_rows(self) -> int:
        now = self._clock()
        elapsed, self._last_tick = now - self._last_tick, now
        min_holds = max(1, math.ceil(self._holds_per_second * elapsed))
        async with self._uow() as uow:
            if self._cursor is None:  # first pass: start counting from now
                _, self._cursor = await uow.stock.busiest(None, min_holds)
                return 0
            hot, self._cursor = await uow.stock.busiest(self._cursor, min_holds)
            for sku, node_id in hot:
                await uow.stock.add_shards(sku, node_id, self._auto_shards)
            await uow.commit()
        return len(hot)
