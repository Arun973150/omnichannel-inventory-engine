import uuid
from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field

from app.domain.models import CartLine, Plan
from app.services.reservations import ReservationResult, ReserveCommand


class LineIn(BaseModel):
    sku: str = Field(min_length=1, max_length=64)
    qty: int = Field(ge=1, le=1000)


class ShipTo(BaseModel):
    lat: float = Field(ge=-90, le=90)
    lon: float = Field(ge=-180, le=180)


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


class ErrorResponse(BaseModel):
    error: str
    message: str
    details: dict[str, Any] = Field(default_factory=dict)
