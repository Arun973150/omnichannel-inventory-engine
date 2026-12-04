import uuid
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta

from app.allocation.base import merge_demand
from app.domain.errors import StockContention, UnknownSku
from app.domain.geo import haversine_km
from app.domain.models import CartLine, NodeOption, Plan
from app.domain.ports import AllocationStrategy
from app.infra.db.repositories import SellableStock
from app.infra.db.uow import UnitOfWork


@dataclass(frozen=True, slots=True)
class ReserveCommand:
    lines: tuple[CartLine, ...]
    ship_lat: float
    ship_lon: float


@dataclass(frozen=True, slots=True)
class ReservationResult:
    reservation_id: uuid.UUID
    expires_at: datetime
    plan: Plan


class _HoldLost(Exception):
    """Another cart took stock between planning and holding."""


class ReservationService:
    """Plans the cheapest fulfilment and holds the units at those nodes.

    Optimistic plan, pessimistic apply: the plan is computed from a lock-free
    read, then applied with conditional UPDATEs inside a savepoint. If any hold
    loses a race, the savepoint is rolled back and we re-plan on fresh data.
    """

    MAX_ATTEMPTS = 3

    def __init__(self, allocator: AllocationStrategy, hold_ttl: timedelta) -> None:
        self._allocator = allocator
        self._hold_ttl = hold_ttl

    async def reserve(self, uow: UnitOfWork, cmd: ReserveCommand) -> ReservationResult:
        demand = merge_demand(cmd.lines)
        known, stock = await uow.stock.catalog(demand.keys())
        unknown = set(demand) - known
        if unknown:
            raise UnknownSku(unknown)

        for attempt in range(self.MAX_ATTEMPTS):
            if attempt:
                stock = await uow.stock.sellable(demand.keys())
            plan = self._allocator.plan(cmd.lines, _node_options(stock, cmd))
            reservation_id = uuid.uuid4()
            sharded = {(row.sku, row.node_id) for row in stock if row.sharded}
            try:
                shards = await self._hold(uow, plan, sharded, str(reservation_id))
            except _HoldLost:
                continue

            expires_at = await uow.reservations.add(
                reservation_id,
                ttl=self._hold_ttl,
                ship_lat=cmd.ship_lat,
                ship_lon=cmd.ship_lon,
                assignments=plan.assignments,
                shards=shards,
                explanation=dict(plan.explanation),
            )
            return ReservationResult(reservation_id, expires_at, plan)

        raise StockContention()

    async def _hold(
        self, uow: UnitOfWork, plan: Plan, sharded: set[tuple[str, str]], ref_id: str
    ) -> dict[tuple[str, str], int | None]:
        """Hold every assignment; returns the shard each one landed on (None: the row)."""
        # Fixed lock order across all transactions rules out deadlocks.
        holds = sorted(plan.assignments, key=lambda a: (a.sku, a.node_id))
        placed: dict[tuple[str, str], int | None] = {}

        # Always in a savepoint, even for one hold: an UPDATE that waited for a
        # row and then no longer matched still keeps that row locked. Rolling
        # back the savepoint drops the lock before we re-plan onto other rows;
        # keeping it would break the lock order and can deadlock.
        async with uow.savepoint():
            for a in holds:
                key = (a.sku, a.node_id)
                held = await uow.stock.hold(*key, a.qty, ref_id, sharded=key in sharded)
                if held is None:
                    raise _HoldLost
                placed[key] = held.shard
        return placed


def _node_options(stock: Sequence[SellableStock], cmd: ReserveCommand) -> list[NodeOption]:
    available: dict[str, dict[str, int]] = defaultdict(dict)
    distance: dict[str, float] = {}
    for row in stock:
        available[row.node_id][row.sku] = row.available
        distance[row.node_id] = haversine_km(cmd.ship_lat, cmd.ship_lon, row.lat, row.lon)
    return [NodeOption(node_id, distance[node_id], skus) for node_id, skus in available.items()]
