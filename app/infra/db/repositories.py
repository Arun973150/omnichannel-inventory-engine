import uuid
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import ColumnElement, func, insert, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.domain.enums import IdempotencyStatus, LedgerReason, OrderStatus, ReservationStatus
from app.domain.models import Assignment
from app.domain.order_status import ACTIVE, check_transition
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

    async def known_skus(self, skus: Collection[str]) -> set[str]:
        rows = await self._session.scalars(select(Sku.sku).where(Sku.sku.in_(skus)))
        return set(rows)

    async def prices(self, skus: Collection[str]) -> dict[str, int]:
        rows = await self._session.execute(
            select(Sku.sku, Sku.price_minor).where(Sku.sku.in_(skus))
        )
        return {sku: price for sku, price in rows}

    async def node_locations(self, node_ids: Collection[str]) -> dict[str, tuple[float, float]]:
        rows = await self._session.execute(
            select(Node.id, Node.lat, Node.lon).where(Node.id.in_(node_ids))
        )
        return {node_id: (lat, lon) for node_id, lat, lon in rows}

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
        result = await self._session.execute(
            update(Stock)
            .where(Stock.sku == sku, Stock.node_id == node_id, qty <= SELLABLE)
            .values(reserved=Stock.reserved + qty)
        )
        if result.rowcount != 1:
            return False
        await self._record(sku, node_id, qty, 0, LedgerReason.HOLD, ref_id)
        return True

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
        result = await self._session.execute(
            update(Stock)
            .where(Stock.sku == sku, Stock.node_id == node_id, Stock.reserved >= qty)
            .values(reserved=Stock.reserved + d_reserved, sold=Stock.sold + d_sold)
        )
        if result.rowcount != 1:
            raise StockInvariantError(f"{reason} of {qty} x {sku}@{node_id} for {ref}")
        await self._record(sku, node_id, d_reserved, d_sold, reason, ref)

    async def _record(
        self, sku: str, node_id: str, d_reserved: int, d_sold: int, reason: LedgerReason, ref: str
    ) -> None:
        await self._session.execute(
            insert(StockLedger).values(
                sku=sku,
                node_id=node_id,
                d_reserved=d_reserved,
                d_sold=d_sold,
                reason=reason,
                ref_id=ref,
            )
        )


class ReservationRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def add(
        self,
        reservation_id: uuid.UUID,
        *,
        expires_at: datetime,
        ship_lat: float,
        ship_lon: float,
        assignments: Sequence[Assignment],
        explanation: dict[str, Any],
    ) -> None:
        self._session.add(
            Reservation(
                id=reservation_id,
                status=ReservationStatus.HELD,
                expires_at=expires_at,
                ship_lat=ship_lat,
                ship_lon=ship_lon,
                explanation=explanation,
            )
        )
        await self._session.flush()
        self._session.add_all(
            ReservationLine(reservation_id=reservation_id, sku=a.sku, node_id=a.node_id, qty=a.qty)
            for a in assignments
        )
        await self._session.flush()

    async def get(self, reservation_id: uuid.UUID) -> Reservation | None:
        return await self._session.scalar(
            select(Reservation)
            .where(Reservation.id == reservation_id)
            .options(selectinload(Reservation.lines))
            .execution_options(populate_existing=True)
        )

    async def start_checkout(self, reservation_id: uuid.UUID) -> Reservation | None:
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
        return None if started is None else await self.get(reservation_id)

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

    async def answer_for_order(self, order_id: uuid.UUID, *, status_code: int, body: str) -> None:
        """Store the first answer for this order; later states never overwrite it."""
        await self._session.execute(
            update(IdempotencyRecord)
            .where(
                IdempotencyRecord.order_id == order_id,
                IdempotencyRecord.status == IdempotencyStatus.IN_PROGRESS,
            )
            .values(status=IdempotencyStatus.DONE, response_code=status_code, response_body=body)
        )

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
        self._session.add(
            Order(
                id=order_id,
                reservation_id=reservation_id,
                status=OrderStatus.PAYMENT_PENDING,
                amount_minor=amount_minor,
                lease_owner=owner,
                lease_until=func.now() + lease,
                attempts=1,
            )
        )
        await self._session.flush()
        self._session.add(OrderEvent(order_id=order_id, to_status=OrderStatus.PAYMENT_PENDING))
        await self._session.flush()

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
        """Move a locked order to `target`, recording the event. Illegal moves raise."""
        check_transition(order.status, target)
        await self._session.execute(
            update(Order)
            .where(Order.id == order.id, Order.status == order.status)
            .values(status=target, updated_at=func.now())
        )
        self._session.add(
            OrderEvent(order_id=order.id, from_status=order.status, to_status=target, detail=detail)
        )
        await self._session.flush()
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

    async def add_shipment(
        self, order_id: uuid.UUID, node_id: str, distance_km: float, lines: Mapping[str, int]
    ) -> None:
        shipment = Shipment(order_id=order_id, node_id=node_id, distance_km=distance_km)
        self._session.add(shipment)
        await self._session.flush()
        self._session.add_all(
            ShipmentLine(shipment_id=shipment.id, sku=sku, qty=qty) for sku, qty in lines.items()
        )
        await self._session.flush()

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
