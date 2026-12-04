"""Interfaces the services depend on. Concrete classes live in app/allocation and app/infra."""

from collections.abc import Sequence
from typing import Protocol

from app.domain.enums import ChargeResult, ChargeState
from app.domain.models import CartLine, NodeOption, Plan


class AllocationStrategy(Protocol):
    name: str

    def plan(self, lines: Sequence[CartLine], nodes: Sequence[NodeOption]) -> Plan:
        """Return a feasible plan, or raise OutOfStock if none exists."""
        ...


class PaymentGateway(Protocol):
    """Every call is keyed, so retries never charge twice."""

    async def charge(self, key: str, amount_minor: int, token: str | None) -> ChargeResult: ...

    async def lookup(self, key: str) -> ChargeState: ...

    async def void(self, key: str) -> ChargeState:
        """Fence the key so a late charge can never land. CHARGED if it already did."""
        ...
