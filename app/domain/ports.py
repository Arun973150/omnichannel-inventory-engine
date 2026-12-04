"""Interfaces the services depend on. Concrete classes live in app/allocation and app/infra."""

from collections.abc import Sequence
from typing import Protocol

from app.domain.models import CartLine, NodeOption, Plan


class AllocationStrategy(Protocol):
    name: str

    def plan(self, lines: Sequence[CartLine], nodes: Sequence[NodeOption]) -> Plan:
        """Return a feasible plan, or raise OutOfStock if none exists."""
        ...
