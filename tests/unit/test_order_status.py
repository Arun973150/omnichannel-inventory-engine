import pytest

from app.domain.enums import OrderStatus
from app.domain.order_status import (
    ACTIVE,
    ANSWERABLE,
    TERMINAL,
    TRANSITIONS,
    IllegalTransition,
    check_transition,
)
from app.faults import Faults, SimulatedCrash


def test_every_status_is_either_active_or_terminal():
    assert set(OrderStatus) == ACTIVE | TERMINAL
    assert not ACTIVE & TERMINAL


def test_money_and_stock_outcomes_are_final():
    for status in (OrderStatus.CONFIRMED, OrderStatus.PAYMENT_DECLINED, OrderStatus.PAYMENT_FAILED):
        assert status in TERMINAL
        assert status in ANSWERABLE


def test_no_path_leads_back_to_pending():
    assert all(OrderStatus.PAYMENT_PENDING not in nxt for nxt in TRANSITIONS.values())


def test_paid_can_only_be_confirmed():
    # Once money is taken the stock must ship: there is no PAID -> failed edge.
    assert TRANSITIONS[OrderStatus.PAID] == {OrderStatus.CONFIRMED}


@pytest.mark.parametrize(
    ("current", "target"),
    [
        (OrderStatus.CONFIRMED, OrderStatus.PAID),
        (OrderStatus.PAYMENT_FAILED, OrderStatus.PAID),
        (OrderStatus.PAID, OrderStatus.PAYMENT_FAILED),
        (OrderStatus.PAYMENT_PENDING, OrderStatus.CONFIRMED),
    ],
)
def test_illegal_transitions_raise(current, target):
    with pytest.raises(IllegalTransition):
        check_transition(current, target)


def test_faults_only_fire_where_asked():
    faults = Faults(frozenset({"after_charge"}), mode="raise")
    faults.crash_point("after_paid")
    with pytest.raises(SimulatedCrash):
        faults.crash_point("after_charge")


def test_simulated_crash_escapes_broad_handlers():
    assert not issubclass(SimulatedCrash, Exception)


def test_unknown_crash_point_is_rejected():
    with pytest.raises(ValueError):
        Faults(frozenset({"typo"}))
