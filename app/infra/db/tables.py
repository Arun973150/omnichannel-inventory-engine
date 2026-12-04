"""ORM mapping of the database schema.

Correctness rules live in the schema itself (CHECK constraints), so a bug in
application code is rejected by Postgres instead of silently overselling.
"""

from __future__ import annotations

import uuid
from datetime import datetime
from enum import StrEnum
from typing import Any

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    Enum,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    MetaData,
    SmallInteger,
    String,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship

from app.domain.enums import (
    IdempotencyStatus,
    LedgerReason,
    NodeKind,
    OrderStatus,
    ReservationStatus,
)

NAMING_CONVENTION = {
    "ix": "ix_%(table_name)s_%(column_0_N_name)s",
    "uq": "uq_%(table_name)s_%(column_0_N_name)s",
    "ck": "ck_%(table_name)s_%(constraint_name)s",
    "fk": "fk_%(table_name)s_%(column_0_name)s_%(referred_table_name)s",
    "pk": "pk_%(table_name)s",
}

ACTIVE_ORDER_STATUSES = (
    OrderStatus.PAYMENT_PENDING,
    OrderStatus.PAYMENT_UNKNOWN,
    OrderStatus.PAID,
)


class Base(DeclarativeBase):
    metadata = MetaData(naming_convention=NAMING_CONVENTION)


def _enum(enum_cls: type[StrEnum], column: str) -> Enum:
    """Store enums as VARCHAR + CHECK so new values need no ALTER TYPE.

    The CHECK constraint is named after the column, so two columns of the same
    enum type in one table get distinct constraint names.
    """
    return Enum(
        enum_cls,
        name=column,
        native_enum=False,
        create_constraint=True,
        length=32,
        values_callable=lambda members: [m.value for m in members],
    )


def _created_at() -> Mapped[datetime]:
    return mapped_column(DateTime(timezone=True), server_default=func.now())


class Node(Base):
    __tablename__ = "nodes"

    id: Mapped[str] = mapped_column(String(32), primary_key=True)
    kind: Mapped[NodeKind] = mapped_column(_enum(NodeKind, "kind"))
    lat: Mapped[float]
    lon: Mapped[float]


class Sku(Base):
    __tablename__ = "skus"
    __table_args__ = (CheckConstraint("price_minor >= 0", name="price_non_negative"),)

    sku: Mapped[str] = mapped_column(String(64), primary_key=True)
    price_minor: Mapped[int] = mapped_column(BigInteger)


class Stock(Base):
    """One row per (sku, node). Only atomic conditional UPDATEs may change it.

    `allotted` is the part of the sellable pool handed to this row's shards
    (see StockShard); the row itself only sells what is left after that.
    """

    __tablename__ = "stock"
    __table_args__ = (
        CheckConstraint("on_hand >= 0", name="on_hand_non_negative"),
        CheckConstraint("safety_stock >= 0", name="safety_non_negative"),
        CheckConstraint("reserved >= 0", name="reserved_non_negative"),
        CheckConstraint("sold >= 0", name="sold_non_negative"),
        CheckConstraint("allotted >= 0", name="allotted_non_negative"),
        # Online demand can never consume safety stock, so it can never oversell.
        CheckConstraint(
            "reserved + sold + allotted <= GREATEST(on_hand - safety_stock, 0)",
            name="no_oversell",
        ),
    )

    sku: Mapped[str] = mapped_column(ForeignKey("skus.sku"), primary_key=True)
    node_id: Mapped[str] = mapped_column(ForeignKey("nodes.id"), primary_key=True)
    on_hand: Mapped[int]
    safety_stock: Mapped[int] = mapped_column(default=0, server_default="0")
    reserved: Mapped[int] = mapped_column(default=0, server_default="0")
    sold: Mapped[int] = mapped_column(default=0, server_default="0")
    allotted: Mapped[int] = mapped_column(default=0, server_default="0")


class StockShard(Base):
    """A slice of one hot (sku, node) row, so its buyers stop queueing on one lock.

    Each shard sells only units allotted to it, and the parent row counts the
    sum of allotments against its own cap. The two CHECKs together keep the
    no-oversell guarantee for the (sku, node) as a whole.
    """

    __tablename__ = "stock_shards"
    __table_args__ = (
        ForeignKeyConstraint(
            ["sku", "node_id"],
            ["stock.sku", "stock.node_id"],
            name="fk_stock_shards_stock",
        ),
        CheckConstraint("reserved >= 0", name="reserved_non_negative"),
        CheckConstraint("sold >= 0", name="sold_non_negative"),
        CheckConstraint("reserved + sold <= allotted", name="within_allotment"),
    )

    sku: Mapped[str] = mapped_column(String(64), primary_key=True)
    node_id: Mapped[str] = mapped_column(String(32), primary_key=True)
    shard: Mapped[int] = mapped_column(SmallInteger, primary_key=True)
    allotted: Mapped[int] = mapped_column(default=0, server_default="0")
    reserved: Mapped[int] = mapped_column(default=0, server_default="0")
    sold: Mapped[int] = mapped_column(default=0, server_default="0")


class StockLedger(Base):
    """Append-only record of every stock movement, used to audit the counters."""

    __tablename__ = "stock_ledger"
    __table_args__ = (
        ForeignKeyConstraint(
            ["sku", "node_id"],
            ["stock.sku", "stock.node_id"],
            name="fk_stock_ledger_stock",
        ),
        Index(None, "sku", "node_id"),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    sku: Mapped[str] = mapped_column(String(64))
    node_id: Mapped[str] = mapped_column(String(32))
    shard: Mapped[int | None] = mapped_column(SmallInteger)
    d_reserved: Mapped[int]
    d_sold: Mapped[int]
    reason: Mapped[LedgerReason] = mapped_column(_enum(LedgerReason, "reason"))
    ref_id: Mapped[str] = mapped_column(String(64))
    created_at: Mapped[datetime] = _created_at()


class Reservation(Base):
    __tablename__ = "reservations"
    __table_args__ = (
        Index(
            "ix_reservations_held_expiry",
            "expires_at",
            postgresql_where=text("status = 'HELD'"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=uuid.uuid4)
    status: Mapped[ReservationStatus] = mapped_column(_enum(ReservationStatus, "status"))
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    ship_lat: Mapped[float]
    ship_lon: Mapped[float]
    explanation: Mapped[dict[str, Any]] = mapped_column(JSONB)
    created_at: Mapped[datetime] = _created_at()

    lines: Mapped[list[ReservationLine]] = relationship(lazy="raise")


class ReservationLine(Base):
    """The pinned allocation plan: which node holds how many units of a SKU."""

    __tablename__ = "reservation_lines"
    __table_args__ = (
        ForeignKeyConstraint(
            ["sku", "node_id"],
            ["stock.sku", "stock.node_id"],
            name="fk_reservation_lines_stock",
        ),
        CheckConstraint("qty > 0", name="qty_positive"),
    )

    reservation_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("reservations.id"), primary_key=True
    )
    sku: Mapped[str] = mapped_column(String(64), primary_key=True)
    node_id: Mapped[str] = mapped_column(String(32), primary_key=True)
    qty: Mapped[int]
    # Which shard holds the units; NULL means the (sku, node) row itself.
    shard: Mapped[int | None] = mapped_column(SmallInteger)


class Order(Base):
    """Doubles as the persisted saga: status is the step, lease marks the owner."""

    __tablename__ = "orders"
    __table_args__ = (
        CheckConstraint("amount_minor >= 0", name="amount_non_negative"),
        Index(
            "ix_orders_active_lease",
            "lease_until",
            postgresql_where=text(
                "status IN ({})".format(", ".join(f"'{s}'" for s in ACTIVE_ORDER_STATUSES))
            ),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=uuid.uuid4)
    reservation_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("reservations.id"), unique=True)
    status: Mapped[OrderStatus] = mapped_column(_enum(OrderStatus, "status"))
    amount_minor: Mapped[int] = mapped_column(BigInteger)
    lease_owner: Mapped[str | None] = mapped_column(String(64))
    lease_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    attempts: Mapped[int] = mapped_column(default=0, server_default="0")
    # X-Request-ID of the request that started the saga; recovery logs under it.
    request_id: Mapped[str | None] = mapped_column(String(64))
    created_at: Mapped[datetime] = _created_at()
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )


class OrderEvent(Base):
    __tablename__ = "order_events"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    order_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("orders.id"), index=True)
    from_status: Mapped[OrderStatus | None] = mapped_column(_enum(OrderStatus, "from_status"))
    to_status: Mapped[OrderStatus] = mapped_column(_enum(OrderStatus, "to_status"))
    detail: Mapped[dict[str, Any] | None] = mapped_column(JSONB)
    created_at: Mapped[datetime] = _created_at()


class Shipment(Base):
    __tablename__ = "shipments"
    __table_args__ = (UniqueConstraint("order_id", "node_id"),)

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    order_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("orders.id"))
    node_id: Mapped[str] = mapped_column(ForeignKey("nodes.id"))
    distance_km: Mapped[float]


class ShipmentLine(Base):
    __tablename__ = "shipment_lines"
    __table_args__ = (CheckConstraint("qty > 0", name="qty_positive"),)

    shipment_id: Mapped[int] = mapped_column(ForeignKey("shipments.id"), primary_key=True)
    sku: Mapped[str] = mapped_column(ForeignKey("skus.sku"), primary_key=True)
    qty: Mapped[int]


class IdempotencyRecord(Base):
    __tablename__ = "idempotency_keys"

    endpoint: Mapped[str] = mapped_column(String(64), primary_key=True)
    key: Mapped[str] = mapped_column(String(255), primary_key=True)
    request_hash: Mapped[str] = mapped_column(String(64))
    status: Mapped[IdempotencyStatus] = mapped_column(_enum(IdempotencyStatus, "status"))
    response_code: Mapped[int | None]
    # Stored as text, not JSONB: JSONB reorders keys, and replays must be byte-identical.
    response_body: Mapped[str | None] = mapped_column(Text)
    order_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("orders.id"), index=True)
    created_at: Mapped[datetime] = _created_at()
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )
