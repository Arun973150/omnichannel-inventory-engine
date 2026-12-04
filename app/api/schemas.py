import uuid
from datetime import datetime
from typing import Annotated, Any

from pydantic import BaseModel, Field, StringConstraints, model_validator

from app.domain.models import CartLine, Plan
from app.services.checkout import CheckoutCommand, OrderView
from app.services.reservations import ReservationResult, ReserveCommand

# Printable text only: Postgres cannot store NUL, and no code needs control chars.
PRINTABLE = r"^[^\x00-\x1f\x7f]+$"
Code = Annotated[str, StringConstraints(min_length=1, max_length=64, pattern=PRINTABLE)]


class LineIn(BaseModel):
    sku: Code
    qty: int = Field(ge=1, le=1000, strict=True)


class ShipTo(BaseModel):
    lat: float = Field(ge=-90, le=90, allow_inf_nan=False)
    lon: float = Field(ge=-180, le=180, allow_inf_nan=False)


class ReservationRequest(BaseModel):
    lines: list[LineIn] = Field(min_length=1, max_length=100)
    ship_to: ShipTo

    def to_command(self) -> ReserveCommand:
        return ReserveCommand(
            lines=tuple(CartLine(line.sku, line.qty) for line in self.lines),
            ship_lat=self.ship_to.lat,
            ship_lon=self.ship_to.lon,
        )


class ShipmentOut(BaseModel):
    node: str
    distance_km: float
    lines: dict[str, int]


def shipments_of(plan: Plan) -> list[ShipmentOut]:
    return [
        ShipmentOut(
            node=node_id,
            distance_km=plan.distances_km[node_id],
            lines={a.sku: a.qty for a in plan.assignments if a.node_id == node_id},
        )
        for node_id in plan.node_ids
    ]


class ReservationResponse(BaseModel):
    reservation_id: uuid.UUID
    status: str
    expires_at: datetime
    shipments: list[ShipmentOut]
    total_distance_km: float

    @classmethod
    def of(cls, result: ReservationResult) -> "ReservationResponse":
        return cls(
            reservation_id=result.reservation_id,
            status="HELD",
            expires_at=result.expires_at,
            shipments=shipments_of(result.plan),
            total_distance_km=result.plan.total_distance_km,
        )


class HoldOut(BaseModel):
    sku: str
    node: str
    qty: int


class ReservationView(BaseModel):
    reservation_id: uuid.UUID
    status: str
    expires_at: datetime
    holds: list[HoldOut]


class StockLevelOut(BaseModel):
    node: str
    on_hand: int
    safety_stock: int
    reserved: int
    sold: int
    sellable: int
    shards: int


class ShardRequest(BaseModel):
    count: int = Field(ge=1, le=64)


class ShardsOut(BaseModel):
    sku: str
    node: str
    shards: int


class ErrorResponse(BaseModel):
    error: str
    message: str
    details: dict[str, Any] = Field(default_factory=dict)


class CheckoutRequest(BaseModel):
    """Check out an existing reservation, or reserve and check out in one call."""

    reservation_id: uuid.UUID | None = None
    lines: list[LineIn] | None = Field(default=None, min_length=1, max_length=100)
    ship_to: ShipTo | None = None
    payment_token: Code | None = None

    @model_validator(mode="after")
    def _one_source(self) -> "CheckoutRequest":
        if (self.reservation_id is None) == (self.lines is None):
            raise ValueError("give exactly one of reservation_id or lines")
        if self.lines is not None and self.ship_to is None:
            raise ValueError("ship_to is required with lines")
        return self

    def to_command(self) -> CheckoutCommand:
        reserve = None
        if self.lines is not None and self.ship_to is not None:
            reserve = ReservationRequest(lines=self.lines, ship_to=self.ship_to).to_command()
        return CheckoutCommand(self.reservation_id, reserve, self.payment_token)


class OrderResponse(BaseModel):
    order_id: uuid.UUID
    reservation_id: uuid.UUID
    status: str
    amount_minor: int
    shipments: list[ShipmentOut]

    @classmethod
    def of(cls, view: OrderView) -> "OrderResponse":
        return cls(
            order_id=view.order_id,
            reservation_id=view.reservation_id,
            status=view.status,
            amount_minor=view.amount_minor,
            shipments=[
                ShipmentOut(node=s.node_id, distance_km=s.distance_km, lines=dict(s.lines))
                for s in view.shipments
            ],
        )


class StockTotalsOut(BaseModel):
    on_hand: int
    safety_stock: int
    reserved: int
    sold: int
    sellable: int
    sharded_rows: int


class StatsOut(BaseModel):
    instance: str
    stock: StockTotalsOut
    reservations: dict[str, int]
    orders: dict[str, int]
    holds_overdue: int
