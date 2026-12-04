from enum import StrEnum


class NodeKind(StrEnum):
    WAREHOUSE = "WAREHOUSE"
    STORE = "STORE"


class ReservationStatus(StrEnum):
    HELD = "HELD"
    CHECKING_OUT = "CHECKING_OUT"
    CONSUMED = "CONSUMED"
    RELEASED = "RELEASED"
    EXPIRED = "EXPIRED"


class OrderStatus(StrEnum):
    PAYMENT_PENDING = "PAYMENT_PENDING"
    PAYMENT_UNKNOWN = "PAYMENT_UNKNOWN"
    PAID = "PAID"
    CONFIRMED = "CONFIRMED"
    PAYMENT_DECLINED = "PAYMENT_DECLINED"
    PAYMENT_FAILED = "PAYMENT_FAILED"


class LedgerReason(StrEnum):
    HOLD = "HOLD"
    RELEASE = "RELEASE"
    EXPIRE = "EXPIRE"
    COMMIT = "COMMIT"


class IdempotencyStatus(StrEnum):
    IN_PROGRESS = "IN_PROGRESS"
    DONE = "DONE"


class ChargeResult(StrEnum):
    """Answer to a charge request."""

    APPROVED = "APPROVED"
    DECLINED = "DECLINED"
    UNKNOWN = "UNKNOWN"  # timeout, 5xx, still processing: may or may not have charged


class ChargeState(StrEnum):
    """What the provider says happened to a charge key."""

    CHARGED = "CHARGED"
    DECLINED = "DECLINED"
    NOT_CHARGED = "NOT_CHARGED"  # voided: can never be charged from now on
    NOT_FOUND = "NOT_FOUND"  # no record yet (it may still be in flight)
    UNKNOWN = "UNKNOWN"  # provider unreachable
