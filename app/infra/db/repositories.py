import uuid
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import (
    ColumnElement,
    Integer,
    String,
    Update,
    func,
    insert,
    literal,
    null,
    select,
    update,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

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
)

# Units online orders may still take at a node.
SELLABLE: ColumnElement[int] = (
    func.greatest(Stock.on_hand - Stock.safety_stock, 0) - Stock.reserved - Stock.sold
)


class StockInvariantError(RuntimeError):
    """A release or sale found fewer reserved units than expected: a bug, never a user error."""


@dataclass(frozen=True, slots=True)
class SellableStock:
    sku: str
    node_id: str
    available: int
    lat: float
    lon: float


class StockRepository:
    """The only code allowed to change stock counters.

    Every change is one atomic conditional UPDATE (never read-modify-write) plus
    a ledger row in the same transaction.
    """

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def catalog(self, skus: Collection[str]) -> tuple[set[str], list[SellableStock]]:
        """Which SKUs exist, and where they can still be sold, in one round trip."""
        rows = await self._session.execute(
            select(Sku.sku, Stock.node_id, SELLABLE, Node.lat, Node.lon)
            .select_from(Sku)
            .outerjoin(Stock, (Stock.sku == Sku.sku) & (SELLABLE > 0))
            .outerjoin(Node, Node.id == Stock.node_id)
            .where(Sku.sku.in_(skus))
        )
        known: set[str] = set()
        stock = []
        for sku, node_id, available, lat, lon in rows:
            known.add(sku)
            if node_id is not None:
                stock.append(SellableStock(sku, node_id, available, lat, lon))
        return known, stock

    async def sellable(self, skus: Collection[str]) -> list[SellableStock]:
        rows = await self._session.execute(
            select(Stock.sku, Stock.node_id, SELLABLE, Node.lat, Node.lon)
            .join(Node, Node.id == Stock.node_id)
            .where(Stock.sku.in_(skus), SELLABLE > 0)
        )
        return [SellableStock(*row) for row in rows]

    async def levels(self, sku: str) -> Sequence[Any]:
        rows = await self._session.execute(
            select(
                Stock.node_id,
                Stock.on_hand,
                Stock.safety_stock,
                Stock.reserved,
                Stock.sold,
                SELLABLE.label("sellable"),
            )
            .where(Stock.sku == sku)
            .order_by(Stock.node_id)
        )
        return rows.all()

    async def hold(self, sku: str, node_id: str, qty: int, ref_id: str) -> bool:
        """Reserve qty units if still sellable. False means someone else got there first."""
        held = update(Stock).where(Stock.sku == sku, Stock.node_id == node_id, qty <= SELLABLE)
        return await self._apply(
            held.values(reserved=Stock.reserved + qty), qty, 0, LedgerReason.HOLD, ref_id
        )

    async def release(
        self, sku: str, node_id: str, qty: int, reason: LedgerReason, ref_id: str
    ) -> None:
        await self._move(sku, node_id, qty, d_reserved=-qty, d_sold=0, reason=reason, ref=ref_id)

    async def commit_sale(self, sku: str, node_id: str, qty: int, ref_id: str) -> None:
        await self._move(
            sku, node_id, qty, d_reserved=-qty, d_sold=qty, reason=LedgerReason.COMMIT, ref=ref_id
        )

    async def _move(
        self,
        sku: str,
        node_id: str,
        qty: int,
        *,
        d_reserved: int,
        d_sold: int,
        reason: LedgerReason,
        ref: str,
    ) -> None:
        moved = (
            update(Stock)
            .where(Stock.sku == sku, Stock.node_id == node_id, Stock.reserved >= qty)
            .values(reserved=Stock.reserved + d_reserved, sold=Stock.sold + d_sold)
        )
        if not await self._apply(moved, d_reserved, d_sold, reason, ref):
            raise StockInvariantError(f"{reason} of {qty} x {sku}@{node_id} for {ref}")

    async def _apply(
        self, change: Update, d_reserved: int, d_sold: int, reason: LedgerReason, ref: str
    ) -> bool:
        """Run a conditional counter UPDATE and write its ledger row in one statement.

        WITH moved AS (UPDATE stock ... RETURNING sku, node_id)
        INSERT INTO stock_ledger SELECT ... FROM moved
        The ledger row exists exactly when the update matched, and it costs one
        round trip instead of two.
        """
        moved = change.returning(Stock.sku, Stock.node_id).cte("moved")
        record = (
            insert(StockLedger)
            .add_cte(moved)
            .from_select(
                ["sku", "node_id", "d_reserved", "d_sold", "reason", "ref_id"],
                select(
                    moved.c.sku,
                    moved.c.node_id,
                    literal(d_reserved, Integer),
                    literal(d_sold, Integer),
                    literal(str(reason), String),
                    literal(ref, String),
                ),
            )
            .returning(StockLedger.id)
        )
        return await self._session.scalar(record) is not None


@dataclass(frozen=True, slots=True)
class FulfilmentLine:
    sku: str
    node_id: str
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
        explanation: dict[str, Any],
    ) -> datetime:
        """Insert the reservation and its lines; returns the expiry (database clock)."""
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
                {"reservation_id": reservation_id, "sku": a.sku, "node_id": a.node_id, "qty": a.qty}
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
            FulfilmentLine(sku, node_id, qty, haversine_km(ship_lat, ship_lon, lat, lon))
            for sku, node_id, qty, ship_lat, ship_lon, lat, lon in rows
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
