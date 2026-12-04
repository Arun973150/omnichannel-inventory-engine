"""Checkout saga states. The order row *is* the persisted saga.

PAYMENT_PENDING ──approved──► PAID ──allocate──► CONFIRMED
     │  │
     │  └──declined──► PAYMENT_DECLINED          (holds released)
     └──timeout/crash──► PAYMENT_UNKNOWN ──charged──► PAID
                              ├──declined──► PAYMENT_DECLINED
                              └──voided───► PAYMENT_FAILED   (holds released)
"""

from app.domain.enums import OrderStatus

TRANSITIONS: dict[OrderStatus, frozenset[OrderStatus]] = {
    OrderStatus.PAYMENT_PENDING: frozenset(
        {OrderStatus.PAID, OrderStatus.PAYMENT_DECLINED, OrderStatus.PAYMENT_UNKNOWN}
    ),
    OrderStatus.PAYMENT_UNKNOWN: frozenset(
        {OrderStatus.PAID, OrderStatus.PAYMENT_DECLINED, OrderStatus.PAYMENT_FAILED}
    ),
    OrderStatus.PAID: frozenset({OrderStatus.CONFIRMED}),
    OrderStatus.CONFIRMED: frozenset(),
    OrderStatus.PAYMENT_DECLINED: frozenset(),
    OrderStatus.PAYMENT_FAILED: frozenset(),
}

ACTIVE = frozenset(s for s, nxt in TRANSITIONS.items() if nxt)
TERMINAL = frozenset(s for s, nxt in TRANSITIONS.items() if not nxt)
# States in which the order has an answer the client can be given.
ANSWERABLE = TERMINAL | {OrderStatus.PAYMENT_UNKNOWN}


class IllegalTransition(RuntimeError):
    pass


def check_transition(current: OrderStatus, target: OrderStatus) -> None:
    if target not in TRANSITIONS[current]:
        raise IllegalTransition(f"{current} -> {target}")
