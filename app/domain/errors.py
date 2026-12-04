from collections.abc import Iterable
from typing import Any


class DomainError(Exception):
    code = "DOMAIN_ERROR"

    def details(self) -> dict[str, Any]:
        return {}


class OutOfStock(DomainError):
    code = "OUT_OF_STOCK"

    def __init__(self, skus: Iterable[str]) -> None:
        self.skus = tuple(sorted(set(skus)))
        super().__init__(f"not enough sellable stock for: {', '.join(self.skus)}")

    def details(self) -> dict[str, Any]:
        return {"skus": list(self.skus)}


class UnknownSku(DomainError):
    code = "UNKNOWN_SKU"

    def __init__(self, skus: Iterable[str]) -> None:
        self.skus = tuple(sorted(set(skus)))
        super().__init__(f"unknown sku: {', '.join(self.skus)}")

    def details(self) -> dict[str, Any]:
        return {"skus": list(self.skus)}


class StockContention(DomainError):
    """Stock kept changing under us; safe for the client to retry with a new key."""

    code = "STOCK_CONTENTION"

    def __init__(self) -> None:
        super().__init__("stock changed concurrently, please retry")


class NotFound(DomainError):
    code = "NOT_FOUND"


class IdempotencyKeyReused(DomainError):
    code = "IDEMPOTENCY_KEY_REUSED"

    def __init__(self) -> None:
        super().__init__("idempotency key was already used with a different request body")
