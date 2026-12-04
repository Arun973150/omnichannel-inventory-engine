import logging
import uuid
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import (
    ColumnElement,
    Integer,
    SmallInteger,
    String,
    Update,
    bindparam,
    cast,
    exists,
    func,
    insert,
    literal,
    null,
    select,
    update,
)
from sqlalchemy.dialects.postgresql import JSONB, aggregate_order_by
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased, selectinload

from app.domain.enums import IdempotencyStatus, LedgerReason, OrderStatus, ReservationStatus
from app.domain.geo import haversine_km
from app.domain.models import Assignment
from app.domain.order_status import ACTIVE, IllegalTransition, check_transition
from app.infra.db.tables import (
    IdempotencyRecord,
    Node,
    Order,
    OrderEvent,
    Reservation,
    ReservationLine,
    Shipment,
    ShipmentLine,
    Sku,
    Stock,
    StockLedger,
    StockShard,
)

log = logging.getLogger("inventory.saga")

# Units the (sku, node) row itself may still sell; its shards sell `allotted`.
SELLABLE: ColumnElement[int] = (
    func.greatest(Stock.on_hand - Stock.safety_stock, 0)
    - Stock.reserved
    - Stock.sold
    - Stock.allotted
)
SHARD_FREE: ColumnElement[int] = StockShard.allotted - StockShard.reserved - StockShard.sold

# Per (sku, node) sums over its shards; no row here means "not sharded".
_SHARDS = (
    select(
        StockShard.sku,
        StockShard.node_id,
        func.count().label("n"),
        func.sum(SHARD_FREE).label("free"),
        func.sum(StockShard.reserved).label("reserved"),
        func.sum(StockShard.sold).label("sold"),
    )
    .group_by(StockShard.sku, StockShard.node_id)
    .subquery("shards")
)
_ON_SHARDS = (_SHARDS.c.sku == Stock.sku) & (_SHARDS.c.node_id == Stock.node_id)
_OF_THIS_ROW = (StockShard.sku == Stock.sku) & (StockShard.node_id == Stock.node_id)
# What the (sku, node) can still sell in total: the row plus all of its shards.
# Correlated (a primary key lookup per row), so it can sit in a join condition.
TOTAL_SELLABLE: ColumnElement[int] = SELLABLE + (
    select(func.coalesce(func.sum(SHARD_FREE), 0)).where(_OF_THIS_ROW).scalar_subquery()
)
IS_SHARDED: ColumnElement[bool] = exists().where(_OF_THIS_ROW)


class StockInvariantError(RuntimeError):
    """A release or sale found fewer reserved units than expected: a bug, never a user error."""


@dataclass(frozen=True, slots=True)
class SellableStock:
    sku: str
    node_id: str
    available: int
    lat: float
    lon: float
    sharded: bool = False


@dataclass(frozen=True, slots=True)
class Held:
    shard: int | None  # None: the units sit on the (sku, node) row itself


@dataclass(frozen=True, slots=True)
class ShardState:
    sku: str
    node_id: str
    row_free: int
    shard_free: tuple[int, ...]


class StockRepository:
    """The only code allowed to change stock counters.

    Every change is one atomic conditional UPDATE (never read-modify-write) plus
    a ledger row, in one statement.

    Lock order, which every transaction that waits for locks follows, so none
    can deadlock: (sku, node) ascending; within one (sku, node) its shards
    first, the row last. A conditional UPDATE that waited and then no longer
    matched keeps its lock in Postgres, so the order must hold for failed
    attempts too. Rebalancing locks the row first, but with SKIP LOCKED: it
    never waits, so it can never be part of a cycle.
    """

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def catalog(self, skus: Collection[str]) -> tuple[set[str], list[SellableStock]]:
        """Which SKUs exist, and where they can still be sold, in one round trip."""
        rows = await self._session.execute(
            select(Sku.sku, Stock.node_id, TOTAL_SELLABLE, Node.lat, Node.lon, IS_SHARDED)
            .select_from(Sku)
            # In the join, not the WHERE: a sold-out SKU must still come back as known.
            .outerjoin(Stock, (Stock.sku == Sku.sku) & (TOTAL_SELLABLE > 0))
            .outerjoin(Node, Node.id == Stock.node_id)
            .where(Sku.sku.in_(skus))
        )
        known: set[str] = set()
        stock = []
        for sku, node_id, available, lat, lon, sharded in rows:
            known.add(sku)
            if node_id is not None:
                stock.append(SellableStock(sku, node_id, available, lat, lon, sharded))
        return known, stock

    async def sellable(self, skus: Collection[str]) -> list[SellableStock]:
        rows = await self._session.execute(
            select(Stock.sku, Stock.node_id, TOTAL_SELLABLE, Node.lat, Node.lon, IS_SHARDED)
            .join(Node, Node.id == Stock.node_id)
            .where(Stock.sku.in_(skus), TOTAL_SELLABLE > 0)
        )
        return [SellableStock(*row) for row in rows]

    async def levels(self, sku: str) -> Sequence[Any]:
        """Per node totals; shards are an internal detail, so their counts are summed in."""
        rows = await self._session.execute(
            select(
                Stock.node_id,
                Stock.on_hand,
                Stock.safety_stock,
                (Stock.reserved + func.coalesce(_SHARDS.c.reserved, 0)).label("reserved"),
                (Stock.sold + func.coalesce(_SHARDS.c.sold, 0)).label("sold"),
                (SELLABLE + func.coalesce(_SHARDS.c.free, 0)).label("sellable"),
                func.coalesce(_SHARDS.c.n, 0).label("shards"),
            )
            .outerjoin(_SHARDS, _ON_SHARDS)
            .where(Stock.sku == sku)
            .order_by(Stock.node_id)
        )
        return rows.all()

    async def hold(
        self, sku: str, node_id: str, qty: int, ref_id: str, *, sharded: bool = False
    ) -> Held | None:
        """Reserve qty units if still sellable. None means someone else got there first.

        A plain row has one lock, so its buyers queue on it. A sharded row's
        buyers take any shard nobody holds; if all are busy they queue on a
        random shard, so the queues stay even. The row is the last resort: it
        keeps a reserve for holds no single shard can serve, and pulls units
        back from idle shards when the stock left is split too thin.
        """
        if not sharded:
            return await self._hold_row(sku, node_id, qty, ref_id)
        held = await self._hold_idle_shard(sku, node_id, qty, ref_id)
        held = held or await self._wait_for_shard(sku, node_id, qty, ref_id)
        held = held or await self._hold_row(sku, node_id, qty, ref_id)
        if held is None and await self._reclaim(sku, node_id, qty):
            held = await self._hold_row(sku, node_id, qty, ref_id)
        return held

    async def _hold_row(self, sku: str, node_id: str, qty: int, ref_id: str) -> Held | None:
        held = (
            update(Stock)
            .where(Stock.sku == sku, Stock.node_id == node_id, qty <= SELLABLE)
            .values(reserved=Stock.reserved + qty)
        )
        return await self._apply(held, qty, 0, LedgerReason.HOLD, ref_id)

    async def _hold_idle_shard(self, sku: str, node_id: str, qty: int, ref_id: str) -> Held | None:
        """Hold on a random shard with room that no one else has locked; never waits.

        SKIP LOCKED with LIMIT keeps the lock on any shard it locked and then
        passed over because a buyer drained it since our snapshot. A failed try
        is rolled back to drop those locks before we queue anywhere: a stray
        lock below the shard we wait on would break the lock order.
        """
        idle = aliased(StockShard)
        pick = (
            select(idle.shard)
            .where(
                idle.sku == sku,
                idle.node_id == node_id,
                qty <= idle.allotted - idle.reserved - idle.sold,
            )
            .order_by(func.random())
            .limit(1)
            .with_for_update(skip_locked=True)
            .scalar_subquery()
        )
        async with self._session.begin_nested() as attempt:
            held = await self._hold_on_shard(sku, node_id, pick, qty, ref_id)
            if held is None:
                await attempt.rollback()
        return held

    async def _wait_for_shard(self, sku: str, node_id: str, qty: int, ref_id: str) -> Held | None:
        """All shards with room are busy: queue on a random one (queues stay even).

        If it ran dry while we waited, try the next shard up: waits only ever
        go up in shard order, so the locks they leave behind keep the order.
        """
        after: int | None = None
        while True:
            pick = select(StockShard.shard).where(
                StockShard.sku == sku, StockShard.node_id == node_id, qty <= SHARD_FREE
            )
            if after is None:
                pick = pick.order_by(func.random())
            else:
                pick = pick.where(StockShard.shard > after).order_by(StockShard.shard)
            shard = await self._session.scalar(pick.limit(1))
            if shard is None:
                return None
            held = await self._hold_on_shard(sku, node_id, literal(shard), qty, ref_id)
            if held is not None:
                return held
            after = shard

    async def _hold_on_shard(
        self, sku: str, node_id: str, shard: ColumnElement[int], qty: int, ref_id: str
    ) -> Held | None:
        held = (
            update(StockShard)
            .where(
                StockShard.sku == sku,
                StockShard.node_id == node_id,
                StockShard.shard == shard,
                qty <= SHARD_FREE,
            )
            .values(reserved=StockShard.reserved + qty)
        )
        return await self._apply(held, qty, 0, LedgerReason.HOLD, ref_id)

    async def _reclaim(self, sku: str, node_id: str, qty: int) -> bool:
        """Pull free units from idle shards back to the row until it can sell qty.

        Takes the row lock (row last, as the order requires), then only shards
        nobody holds. Moves nothing and returns False if that is not enough.
        """
        row_free = await self._session.scalar(
            select(SELLABLE).where(Stock.sku == sku, Stock.node_id == node_id).with_for_update()
        )
        if row_free is None:
            return False
        short = qty - row_free
        idle = await self._session.execute(
            select(StockShard.shard, SHARD_FREE)
            .where(StockShard.sku == sku, StockShard.node_id == node_id, SHARD_FREE > 0)
            .order_by(StockShard.shard)
            .with_for_update(skip_locked=True)
        )
        deltas: dict[int, int] = {}
        for shard, free in idle:
            if short <= 0:
                break
            deltas[shard] = -min(free, short)
            short += deltas[shard]
        if short > 0:
            return False
        await self._shift(sku, node_id, deltas)
        return True

    async def _shift(self, sku: str, node_id: str, deltas: Mapping[int, int]) -> None:
        """Change shard allotments by deltas, and the row's `allotted` by their sum.

        Callers hold the row and those shards locked, so units only move between
        rows they own and the (sku, node) total is unchanged.
        """
        if not deltas:
            return
        shards = StockShard.__table__
        await self._session.execute(  # one executemany for all shards
            update(shards)
            .where(
                shards.c.sku == sku,
                shards.c.node_id == node_id,
                shards.c.shard == bindparam("s"),
            )
            .values(allotted=shards.c.allotted + bindparam("d")),
            [{"s": shard, "d": d} for shard, d in deltas.items()],
        )
        await self._session.execute(
            update(Stock)
            .where(Stock.sku == sku, Stock.node_id == node_id)
            .values(allotted=Stock.allotted + sum(deltas.values()))
        )

    async def release(
        self, sku: str, node_id: str, shard: int | None, qty: int, reason: LedgerReason, ref_id: str
    ) -> None:
        await self._move(sku, node_id, shard, qty, d_sold=0, reason=reason, ref=ref_id)

    async def commit_sale(
        self, sku: str, node_id: str, shard: int | None, qty: int, ref_id: str
    ) -> None:
        await self._move(
            sku, node_id, shard, qty, d_sold=qty, reason=LedgerReason.COMMIT, ref=ref_id
        )

    async def _move(
        self,
        sku: str,
        node_id: str,
        shard: int | None,
        qty: int,
        *,
        d_sold: int,
        reason: LedgerReason,
        ref: str,
    ) -> None:
        """Take qty off `reserved` (and add d_sold to `sold`) where the hold was placed."""
        moved: Update
        if shard is None:
            moved = (
                update(Stock)
                .where(Stock.sku == sku, Stock.node_id == node_id, Stock.reserved >= qty)
                .values(reserved=Stock.reserved - qty, sold=Stock.sold + d_sold)
            )
        else:
            moved = (
                update(StockShard)
                .where(
                    StockShard.sku == sku,
                    StockShard.node_id == node_id,
                    StockShard.shard == shard,
                    StockShard.reserved >= qty,
                )
                .values(reserved=StockShard.reserved - qty, sold=StockShard.sold + d_sold)
            )
        if await self._apply(moved, -qty, d_sold, reason, ref) is None:
            raise StockInvariantError(f"{reason} of {qty} x {sku}@{node_id}/{shard} for {ref}")

    async def _apply(
        self, change: Update, d_reserved: int, d_sold: int, reason: LedgerReason, ref: str
    ) -> Held | None:
        """Run a conditional counter UPDATE and write its ledger row in one statement.

        WITH moved AS (UPDATE ... RETURNING sku, node_id, shard)
        INSERT INTO stock_ledger SELECT ... FROM moved
        The ledger row exists exactly when the update matched, and it costs one
        round trip instead of two.
        """
        on_shard = change.entity_description["entity"] is StockShard
        shard = StockShard.shard if on_shard else cast(null(), SmallInteger)
        moved = change.returning(
            change.table.c.sku, change.table.c.node_id, shard.label("shard")
        ).cte("moved")
        record = (
            insert(StockLedger)
            .add_cte(moved)
            .from_select(
                ["sku", "node_id", "shard", "d_reserved", "d_sold", "reason", "ref_id"],
                select(
                    moved.c.sku,
                    moved.c.node_id,
                    moved.c.shard,
                    literal(d_reserved, Integer),
                    literal(d_sold, Integer),
                    literal(str(reason), String),
                    literal(ref, String),
                ),
            )
            .returning(StockLedger.shard)
        )
        row = (await self._session.execute(record)).first()
        return None if row is None else Held(row.shard)

    # --- hot-row sharding -------------------------------------------------

    async def busiest(
        self, after_id: int | None, min_holds: int
    ) -> tuple[list[tuple[str, str]], int]:
        """Unsharded (sku, node) rows with at least min_holds holds since after_id.

        Reads only ledger rows newer than the caller's cursor (a primary key
        range scan) and returns the new cursor. after_id None only sets it.
        """
        last = await self._session.scalar(select(func.coalesce(func.max(StockLedger.id), 0)))
        assert last is not None
        if after_id is None:
            return [], last
        rows = await self._session.execute(
            select(StockLedger.sku, StockLedger.node_id)
            .where(
                StockLedger.id > after_id,
                StockLedger.id <= last,
                StockLedger.reason == LedgerReason.HOLD,
                ~exists().where(
                    StockShard.sku == StockLedger.sku, StockShard.node_id == StockLedger.node_id
                ),
            )
            .group_by(StockLedger.sku, StockLedger.node_id)
            .having(func.count() >= min_holds)
        )
        return [(sku, node_id) for sku, node_id in rows], last

    async def add_shards(self, sku: str, node_id: str, count: int) -> bool:
        """Create shards 0..count-1 (existing ones are kept). False if no such row."""
        exists = await self._session.scalar(
            select(Stock.sku).where(Stock.sku == sku, Stock.node_id == node_id)
        )
        if exists is None:
            return False
        await self._session.execute(
            pg_insert(StockShard)
            .values([{"sku": sku, "node_id": node_id, "shard": i} for i in range(count)])
            .on_conflict_do_nothing()
        )
        return True

    async def shard_states(self) -> list[ShardState]:
        """Free units on every sharded row and each of its shards (no locks taken)."""
        rows = await self._session.execute(
            select(
                Stock.sku,
                Stock.node_id,
                SELLABLE,
                func.array_agg(aggregate_order_by(SHARD_FREE, StockShard.shard)),
            )
            .join(StockShard, (StockShard.sku == Stock.sku) & (StockShard.node_id == Stock.node_id))
            .group_by(Stock.sku, Stock.node_id)
        )
        return [ShardState(sku, node, row_free, tuple(free)) for sku, node, row_free, free in rows]

    async def rebalance(self, sku: str, node_id: str, targets: Sequence[int]) -> bool:
        """Move free units between the row and its shards so shard i has targets[i] free.

        Never waits for a lock: the row and only the shards nobody holds right
        now are locked (SKIP LOCKED); busy shards keep what they have. Units only
        move between rows this transaction locked, so the sum is unchanged and
        both CHECKs hold. A shard gets less than its target if the locked rows
        do not have enough. False if the row itself was busy.
        """
        row_free = await self._session.scalar(
            select(SELLABLE)
            .where(Stock.sku == sku, Stock.node_id == node_id)
            .with_for_update(skip_locked=True)
        )
        if row_free is None:
            return False
        shards = (
            await self._session.execute(
                select(StockShard.shard, SHARD_FREE)
                .where(StockShard.sku == sku, StockShard.node_id == node_id)
                .order_by(StockShard.shard)
                .with_for_update(skip_locked=True)
            )
        ).all()
        budget = row_free + sum(free for _, free in shards)
        deltas: dict[int, int] = {}
        for shard, free in shards:
            give = min(targets[shard] if shard < len(targets) else 0, budget)
            budget -= give
            if give != free:
                deltas[shard] = give - free
        await self._shift(sku, node_id, deltas)
        return True
        await self._session.execute(
            update(StockShard)
            .where(
                StockShard.sku == sku,
                StockShard.node_id == node_id,
                StockShard.shard == bindparam("s"),
            )
            .values(allotted=StockShard.allotted + bindparam("d")),
            deltas,
            execution_options={"synchronize_session": False},
        )
        await self._session.execute(
            update(Stock)
            .where(Stock.sku == sku, Stock.node_id == node_id)
            .values(allotted=Stock.allotted + sum(d["d"] for d in deltas))
        )
        return True


@dataclass(frozen=True, slots=True)
class FulfilmentLine:
    sku: str
    node_id: str
    shard: int | None
    qty: int
    distance_km: float


class ReservationRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def add(
        self,
        reservation_id: uuid.UUID,
        *,
        ttl: timedelta,
        ship_lat: float,
        ship_lon: float,
        assignments: Sequence[Assignment],
        shards: Mapping[tuple[str, str], int | None],
        explanation: dict[str, Any],
    ) -> datetime:
        """Insert the reservation and its lines; returns the expiry (database clock).

        shards says where each (sku, node) hold was placed, so it is released there.
        """
        expires_at = await self._session.scalar(
            insert(Reservation)
            .values(
                id=reservation_id,
                status=ReservationStatus.HELD,
                expires_at=func.now() + ttl,
                ship_lat=ship_lat,
                ship_lon=ship_lon,
                explanation=explanation,
            )
            .returning(Reservation.expires_at)
        )
        await self._session.execute(
            insert(ReservationLine),
            [
                {
                    "reservation_id": reservation_id,
                    "sku": a.sku,
                    "node_id": a.node_id,
                    "shard": shards.get((a.sku, a.node_id)),
                    "qty": a.qty,
                }
                for a in assignments
            ],
        )
        assert expires_at is not None
        return expires_at

    async def get(self, reservation_id: uuid.UUID) -> Reservation | None:
        return await self._session.scalar(
            select(Reservation)
            .where(Reservation.id == reservation_id)
            .options(selectinload(Reservation.lines))
            .execution_options(populate_existing=True)
        )

    async def start_checkout(self, reservation_id: uuid.UUID) -> bool:
        """HELD and unexpired -> CHECKING_OUT in one statement.

        From then on the expiry sweeper ignores it, so a slow or unknown payment
        never loses its stock. If the sweeper holds the row lock, this waits and
        then sees EXPIRED: exactly one of the two wins.
        """
        started = await self._session.scalar(
            update(Reservation)
            .where(
                Reservation.id == reservation_id,
                Reservation.status == ReservationStatus.HELD,
                Reservation.expires_at > func.now(),
            )
            .values(status=ReservationStatus.CHECKING_OUT)
            .returning(Reservation.id)
        )
        return started is not None

    async def exists(self, reservation_id: uuid.UUID) -> bool:
        found = await self._session.scalar(
            select(Reservation.id).where(Reservation.id == reservation_id)
        )
        return found is not None

    async def amount_minor(self, reservation_id: uuid.UUID) -> int:
        total = await self._session.scalar(
            select(func.sum(ReservationLine.qty * Sku.price_minor))
            .join(Sku, Sku.sku == ReservationLine.sku)
            .where(ReservationLine.reservation_id == reservation_id)
        )
        return int(total or 0)

    async def fulfilment_lines(self, reservation_id: uuid.UUID) -> list[FulfilmentLine]:
        """The pinned holds with each node's distance to the address, in lock order."""
        rows = await self._session.execute(
            select(
                ReservationLine.sku,
                ReservationLine.node_id,
                ReservationLine.shard,
                ReservationLine.qty,
                Reservation.ship_lat,
                Reservation.ship_lon,
                Node.lat,
                Node.lon,
            )
            .join(Reservation, Reservation.id == ReservationLine.reservation_id)
            .join(Node, Node.id == ReservationLine.node_id)
            .where(ReservationLine.reservation_id == reservation_id)
            .order_by(ReservationLine.sku, ReservationLine.node_id)
        )
        return [
            FulfilmentLine(sku, node_id, shard, qty, haversine_km(ship_lat, ship_lon, lat, lon))
            for sku, node_id, shard, qty, ship_lat, ship_lon, lat, lon in rows
        ]

    async def lock_expired(self, limit: int) -> list[Reservation]:
        """Lock HELD reservations past their expiry (by database time).

        SKIP LOCKED lets sweepers on every replica run at once without ever
        picking the same reservation, and without waiting on each other.
        """
        rows = await self._session.scalars(
            select(Reservation)
            .where(
                Reservation.status == ReservationStatus.HELD, Reservation.expires_at < func.now()
            )
            .order_by(Reservation.expires_at)
            .limit(limit)
            .with_for_update(skip_locked=True)
            .options(selectinload(Reservation.lines))
        )
        return list(rows)

    async def set_status(self, reservation_id: uuid.UUID, status: ReservationStatus) -> None:
        await self._session.execute(
            update(Reservation).where(Reservation.id == reservation_id).values(status=status)
        )


class IdempotencyRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def claim(self, endpoint: str, key: str, request_hash: str) -> IdempotencyRecord | None:
        """Insert the key. Returns None if we own it now, else the existing record.

        A concurrent claim of the same key blocks on the unique index until the
        first transaction finishes, so callers never see a half-written record.
        """
        inserted = await self._session.scalar(
            pg_insert(IdempotencyRecord)
            .values(
                endpoint=endpoint,
                key=key,
                request_hash=request_hash,
                status=IdempotencyStatus.IN_PROGRESS,
            )
            .on_conflict_do_nothing()
            .returning(IdempotencyRecord.key)
        )
        if inserted is not None:
            return None
        return await self._session.scalar(
            select(IdempotencyRecord)
            .where(IdempotencyRecord.endpoint == endpoint, IdempotencyRecord.key == key)
            .execution_options(populate_existing=True)
        )

    async def get(self, endpoint: str, key: str) -> IdempotencyRecord | None:
        return await self._session.scalar(
            select(IdempotencyRecord)
            .where(IdempotencyRecord.endpoint == endpoint, IdempotencyRecord.key == key)
            .execution_options(populate_existing=True)
        )

    async def attach_order(self, endpoint: str, key: str, order_id: uuid.UUID) -> None:
        await self._session.execute(
            update(IdempotencyRecord)
            .where(IdempotencyRecord.endpoint == endpoint, IdempotencyRecord.key == key)
            .values(order_id=order_id)
        )

    async def answer_for_order(self, order_id: uuid.UUID, *, status_code: int, body: str) -> bool:
        """Store the first answer for this order; later states never overwrite it.

        True if this call stored it (so the caller may return it directly).
        """
        result = await self._session.execute(
            update(IdempotencyRecord)
            .where(
                IdempotencyRecord.order_id == order_id,
                IdempotencyRecord.status == IdempotencyStatus.IN_PROGRESS,
            )
            .values(status=IdempotencyStatus.DONE, response_code=status_code, response_body=body)
        )
        return result.rowcount > 0  # type: ignore[attr-defined]

    async def complete(
        self,
        endpoint: str,
        key: str,
        *,
        status_code: int,
        body: str,
        order_id: uuid.UUID | None = None,
    ) -> None:
        await self._session.execute(
            update(IdempotencyRecord)
            .where(IdempotencyRecord.endpoint == endpoint, IdempotencyRecord.key == key)
            .values(
                status=IdempotencyStatus.DONE,
                response_code=status_code,
                response_body=body,
                order_id=order_id,
            )
        )


@dataclass(frozen=True, slots=True)
class ShipmentRow:
    node_id: str
    distance_km: float
    lines: Mapping[str, int]


class OrderRepository:
    """Orders double as persisted sagas. Every status change is a guarded transition."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def create(
        self,
        order_id: uuid.UUID,
        *,
        reservation_id: uuid.UUID,
        amount_minor: int,
        owner: str,
        lease: timedelta,
        request_id: str | None = None,
    ) -> None:
        """Insert the order and its first event in one statement."""
        created = (
            insert(Order)
            .values(
                id=order_id,
                reservation_id=reservation_id,
                status=OrderStatus.PAYMENT_PENDING,
                amount_minor=amount_minor,
                lease_owner=owner,
                lease_until=func.now() + lease,
                attempts=1,
                request_id=request_id,
            )
            .returning(Order.id)
            .cte("created")
        )
        await self._session.execute(
            insert(OrderEvent)
            .add_cte(created)
            .from_select(
                ["order_id", "to_status"],
                select(created.c.id, literal(str(OrderStatus.PAYMENT_PENDING), String)),
            )
        )

    async def get(self, order_id: uuid.UUID) -> Order | None:
        return await self._session.scalar(
            select(Order).where(Order.id == order_id).execution_options(populate_existing=True)
        )

    async def lock(self, order_id: uuid.UUID) -> Order | None:
        """Row-lock the order for the rest of the transaction."""
        return await self._session.scalar(
            select(Order)
            .where(Order.id == order_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )

    async def transition(
        self, order: Order, target: OrderStatus, detail: dict[str, Any] | None = None
    ) -> None:
        """Move a locked order to `target` and record the event, in one statement.

        Illegal moves raise before touching the database. The UPDATE is still
        guarded by the current status, so a stale caller changes nothing.
        """
        check_transition(order.status, target)
        moved = (
            update(Order)
            .where(Order.id == order.id, Order.status == order.status)
            .values(status=target, updated_at=func.now())
            .returning(Order.id)
            .cte("moved")
        )
        recorded = await self._session.scalar(
            insert(OrderEvent)
            .add_cte(moved)
            .from_select(
                ["order_id", "from_status", "to_status", "detail"],
                select(
                    moved.c.id,
                    literal(str(order.status), String),
                    literal(str(target), String),
                    literal(detail, JSONB) if detail is not None else null(),
                ),
            )
            .returning(OrderEvent.id)
        )
        if recorded is None:
            raise IllegalTransition(f"order {order.id} is no longer {order.status}")
        log.info("order %s %s -> %s", order.id, order.status, target)
        order.status = target

    async def claim_lease(self, order_id: uuid.UUID, owner: str, lease: timedelta) -> bool:
        """Take (or renew) ownership of an unfinished saga if no one else holds it."""
        claimed = await self._session.scalar(
            update(Order)
            .where(
                Order.id == order_id,
                Order.status.in_(ACTIVE),
                (Order.lease_owner == owner)
                | Order.lease_until.is_(None)
                | (Order.lease_until < func.now()),
            )
            .values(lease_owner=owner, lease_until=func.now() + lease, attempts=Order.attempts + 1)
            .returning(Order.id)
        )
        return claimed is not None

    async def park(self, order_id: uuid.UUID, delay: timedelta) -> None:
        """Give up ownership; any replica may resume the saga after `delay`."""
        await self._session.execute(
            update(Order)
            .where(Order.id == order_id)
            .values(lease_owner=None, lease_until=func.now() + delay)
        )

    async def lock_due(self, limit: int) -> list[uuid.UUID]:
        """Unfinished sagas whose lease ran out: crashed owners or parked retries."""
        rows = await self._session.scalars(
            select(Order.id)
            .where(
                Order.status.in_(ACTIVE),
                Order.lease_until.is_(None) | (Order.lease_until < func.now()),
            )
            .order_by(Order.lease_until)
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
        return list(rows)

    async def age_seconds(self, order: Order) -> float:
        age = await self._session.scalar(
            select(func.now() - Order.created_at).where(Order.id == order.id)
        )
        return age.total_seconds() if age is not None else 0.0

    async def add_shipments(self, order_id: uuid.UUID, shipments: Sequence[ShipmentRow]) -> None:
        """All shipments in one INSERT, all their lines in a second."""
        ids = await self._session.execute(
            insert(Shipment)
            .values(
                [
                    {"order_id": order_id, "node_id": s.node_id, "distance_km": s.distance_km}
                    for s in shipments
                ]
            )
            .returning(Shipment.node_id, Shipment.id)
        )
        shipment_id = dict(ids.all())
        await self._session.execute(
            insert(ShipmentLine),
            [
                {"shipment_id": shipment_id[s.node_id], "sku": sku, "qty": qty}
                for s in shipments
                for sku, qty in s.lines.items()
            ],
        )

    async def shipments(self, order_id: uuid.UUID) -> list[ShipmentRow]:
        rows = await self._session.execute(
            select(Shipment.node_id, Shipment.distance_km, ShipmentLine.sku, ShipmentLine.qty)
            .join(ShipmentLine, ShipmentLine.shipment_id == Shipment.id)
            .where(Shipment.order_id == order_id)
            .order_by(Shipment.distance_km, Shipment.node_id, ShipmentLine.sku)
        )
        grouped: dict[str, ShipmentRow] = {}
        for node_id, distance_km, sku, qty in rows:
            row = grouped.setdefault(node_id, ShipmentRow(node_id, distance_km, {}))
            row.lines[sku] = qty  # type: ignore[index]
        return list(grouped.values())


def _total(column: Any) -> ColumnElement[int]:
    return func.coalesce(func.sum(column), 0)


@dataclass(frozen=True, slots=True)
class StockTotals:
    on_hand: int
    safety_stock: int
    reserved: int
    sold: int
    sellable: int
    sharded_rows: int


@dataclass(frozen=True, slots=True)
class SystemStats:
    stock: StockTotals
    reservations: dict[ReservationStatus, int]
    orders: dict[OrderStatus, int]
    holds_overdue: int


class StatsRepository:
    """Cluster-wide counts for /stats and /metrics. Read only, takes no locks.

    The counts are plain aggregates: cheap at this scale, but a large shop
    would keep them in counters instead of scanning orders and reservations.
    """

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def snapshot(self) -> SystemStats:
        return SystemStats(
            stock=await self.stock(),
            reservations=await self.reservations(),
            orders=await self.orders(),
            holds_overdue=await self.holds_overdue(),
        )

    async def stock(self) -> StockTotals:
        def over_shards(column: Any) -> ColumnElement[int]:
            return select(_total(column)).scalar_subquery()

        sharded = select(func.count()).select_from(
            select(StockShard.sku, StockShard.node_id).distinct().subquery()
        )
        row = await self._session.execute(
            select(
                _total(Stock.on_hand),
                _total(Stock.safety_stock),
                _total(Stock.reserved) + over_shards(StockShard.reserved),
                _total(Stock.sold) + over_shards(StockShard.sold),
                _total(SELLABLE) + over_shards(SHARD_FREE),
                sharded.scalar_subquery(),
            )
        )
        return StockTotals(*row.one())

    async def reservations(self) -> dict[ReservationStatus, int]:
        rows = await self._session.execute(
            select(Reservation.status, func.count()).group_by(Reservation.status)
        )
        return {s: 0 for s in ReservationStatus} | {status: n for status, n in rows}

    async def orders(self) -> dict[OrderStatus, int]:
        rows = await self._session.execute(
            select(Order.status, func.count()).group_by(Order.status)
        )
        return {s: 0 for s in OrderStatus} | {status: n for status, n in rows}

    async def holds_overdue(self) -> int:
        """HELD past expires_at: the expiry worker's backlog, normally 0."""
        return (
            await self._session.scalar(
                select(func.count())
                .select_from(Reservation)
                .where(
                    Reservation.status == ReservationStatus.HELD,
                    Reservation.expires_at < func.now(),
                )
            )
            or 0
        )
