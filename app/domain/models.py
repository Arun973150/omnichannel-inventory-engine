from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True, slots=True)
class CartLine:
    sku: str
    qty: int

    def __post_init__(self) -> None:
        if self.qty <= 0:
            raise ValueError(f"qty must be positive, got {self.qty} for {self.sku}")


@dataclass(frozen=True, slots=True)
class NodeOption:
    """A fulfilment node as seen by the allocator for one order.

    `available` is what online orders may still take: safety stock, holds and
    sales are already subtracted.
    """

    node_id: str
    distance_km: float
    available: Mapping[str, int]


@dataclass(frozen=True, slots=True)
class Assignment:
    node_id: str
    sku: str
    qty: int


@dataclass(frozen=True, slots=True)
class Plan:
    """Which node ships how many units of each SKU. One node = one shipment."""

    assignments: tuple[Assignment, ...]
    node_ids: tuple[str, ...]
    total_distance_km: float
    distances_km: Mapping[str, float] = field(default_factory=dict)
    explanation: Mapping[str, Any] = field(default_factory=dict, compare=False)

    @property
    def shipments(self) -> int:
        return len(self.node_ids)
