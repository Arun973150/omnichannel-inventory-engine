from collections.abc import Iterable


class DomainError(Exception):
    code = "DOMAIN_ERROR"


class OutOfStock(DomainError):
    code = "OUT_OF_STOCK"

    def __init__(self, skus: Iterable[str]) -> None:
        self.skus = tuple(sorted(set(skus)))
        super().__init__(f"not enough sellable stock for: {', '.join(self.skus)}")
