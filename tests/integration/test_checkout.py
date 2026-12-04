"""Checkout saga against a misbehaving payment provider, across two replicas."""

import asyncio

import httpx
from sqlalchemy import select, text, update
from sqlalchemy.ext.asyncio import AsyncEngine

from app.domain.enums import OrderStatus, ReservationStatus
from app.infra.db.tables import Order, Reservation
from app.infra.payment_http import HttpPaymentGateway
from app.services.expiry import HoldExpiryService
from tests.integration.helpers import (
    HOME,
    assert_ledger_matches_counters,
    body,
    checkout,
    counters,
    drive_recovery,
    order_status,
    reserve,
    seed,
)

NODES = {"W1": 10.0, "W2": 50.0}


async def reservation_status(engine: AsyncEngine, reservation_id: str) -> ReservationStatus:
    async with engine.connect() as conn:
        return await conn.scalar(select(Reservation.status).where(Reservation.id == reservation_id))


async def held(client, key: str, qty: int = 2) -> str:
    response = await reserve(client, key, {"A": qty})
    assert response.status_code == 201, response.text
    return body(response)["reservation_id"]


async def test_approved_checkout_sells_and_ships(clean_engine, make_replicas, payments):
    await seed(clean_engine, NODES, [("A", "W1", 5, 0)], price_minor=1250)
    app1, _ = await make_replicas(gateway=payments.gateway)
    reservation_id = await held(app1, "r1")

    response = await checkout(app1, "c1", reservation_id=reservation_id)

    assert response.status_code == 201, response.text
    order = body(response)
    assert order["status"] == "CONFIRMED"
    assert order["amount_minor"] == 2500
    assert order["shipments"] == [{"node": "W1", "distance_km": 10.0, "lines": {"A": 2}}]
    assert (await counters(clean_engine))[("A", "W1")] == {"on_hand": 5, "reserved": 0, "sold": 2}
    assert await reservation_status(clean_engine, reservation_id) == ReservationStatus.CONSUMED
    assert (await app1.get(f"/orders/{order['order_id']}")).json() == order
    charge = (await payments.ledger())["charges"][order["order_id"]]
    assert charge == {"status": "succeeded", "amount_minor": 2500}
    await assert_ledger_matches_counters(clean_engine)


async def test_one_call_checkout_reserves_and_buys(clean_engine, make_replicas, payments):
    await seed(clean_engine, NODES, [("A", "W1", 1, 0), ("B", "W2", 1, 0)])
    app1, _ = await make_replicas(gateway=payments.gateway)

    response = await checkout(
        app1, "c1", lines=[{"sku": "A", "qty": 1}, {"sku": "B", "qty": 1}], ship_to=HOME
    )

    assert response.status_code == 201, response.text
    assert [s["node"] for s in body(response)["shipments"]] == ["W1", "W2"]
    await assert_ledger_matches_counters(clean_engine)


async def test_decline_releases_the_holds(clean_engine, make_replicas, payments):
    await seed(clean_engine, NODES, [("A", "W1", 5, 0)])
    app1, _ = await make_replicas(gateway=payments.gateway)
    reservation_id = await held(app1, "r1")

    response = await checkout(app1, "c1", token="tok_decline", reservation_id=reservation_id)

    assert response.status_code == 402
    assert body(response)["status"] == "PAYMENT_DECLINED"
    assert (await counters(clean_engine))[("A", "W1")]["reserved"] == 0
    assert await reservation_status(clean_engine, reservation_id) == ReservationStatus.RELEASED
    again = await checkout(app1, "c2", reservation_id=reservation_id)
    assert again.status_code == 409
    assert body(again)["error"] == "RESERVATION_NOT_ACTIVE"
    await assert_ledger_matches_counters(clean_engine)


async def test_unknown_reservation_is_404_and_bad_body_is_422(clean_engine, make_replicas):
    app1, _ = await make_replicas()
    missing = await checkout(app1, "c1", reservation_id="00000000-0000-0000-0000-000000000000")
    assert missing.status_code == 404
    both = await checkout(app1, "c2", reservation_id=None)
    assert both.status_code == 422


async def test_charged_but_timed_out_is_reconciled_to_confirmed(
    clean_engine, make_replicas, payments
):
    await seed(clean_engine, NODES, [("A", "W1", 5, 0)])
    app1, app2 = await make_replicas(gateway=payments.gateway)
    reservation_id = await held(app1, "r1")

    response = await checkout(
        app1, "c1", token="tok_timeout_charged", reservation_id=reservation_id
    )

    assert response.status_code == 202
    order_id = body(response)["order_id"]
    assert body(response)["status"] == "PAYMENT_UNKNOWN"
    assert (await counters(clean_engine))[("A", "W1")]["reserved"] == 2  # never lost meanwhile

    assert await drive_recovery(app2, clean_engine, order_id) == OrderStatus.CONFIRMED
    assert (await counters(clean_engine))[("A", "W1")] == {"on_hand": 5, "reserved": 0, "sold": 2}
    # The key keeps its first answer; the order itself shows the outcome.
    replay = await checkout(app2, "c1", token="tok_timeout_charged", reservation_id=reservation_id)
    assert (replay.status_code, replay.content) == (202, response.content)
    assert replay.headers["Idempotent-Replayed"] == "true"
    assert (await app2.get(f"/orders/{order_id}")).json()["status"] == "CONFIRMED"
    await assert_ledger_matches_counters(clean_engine)


async def test_lost_charge_is_voided_and_holds_released(clean_engine, make_replicas, payments):
    await seed(clean_engine, NODES, [("A", "W1", 5, 0)])
    app1, app2 = await make_replicas(gateway=payments.gateway)
    reservation_id = await held(app1, "r1")

    response = await checkout(app1, "c1", token="tok_timeout_lost", reservation_id=reservation_id)
    order_id = body(response)["order_id"]

    assert await drive_recovery(app2, clean_engine, order_id) == OrderStatus.PAYMENT_FAILED
    assert (await counters(clean_engine))[("A", "W1")]["reserved"] == 0
    assert (await payments.ledger())["charges"][order_id]["status"] == "voided"
    await assert_ledger_matches_counters(clean_engine)


async def test_late_charge_after_void_is_refused(clean_engine, make_replicas, make_payments):
    payments = await make_payments(late_delay_s=60)  # lands only when we say so
    await seed(clean_engine, NODES, [("A", "W1", 5, 0)])
    app1, app2 = await make_replicas(gateway=payments.gateway)
    reservation_id = await held(app1, "r1")

    response = await checkout(app1, "c1", token="tok_timeout_late", reservation_id=reservation_id)
    order_id = body(response)["order_id"]
    assert await drive_recovery(app2, clean_engine, order_id) == OrderStatus.PAYMENT_FAILED

    await payments.client.post("/admin/deliver-late")  # the stuck request finally arrives
    ledger = await payments.ledger()
    assert ledger["late_refused"] == [order_id]
    assert ledger["charges"][order_id]["status"] == "voided"  # money never taken
    assert (await counters(clean_engine))[("A", "W1")]["reserved"] == 0


async def test_late_charge_within_grace_is_honoured(clean_engine, make_replicas, make_payments):
    payments = await make_payments(late_delay_s=60)
    await seed(clean_engine, NODES, [("A", "W1", 5, 0)])
    app1, app2 = await make_replicas(gateway=payments.gateway, unknown_grace_seconds=30)
    reservation_id = await held(app1, "r1")

    response = await checkout(app1, "c1", token="tok_timeout_late", reservation_id=reservation_id)
    order_id = body(response)["order_id"]
    await asyncio.sleep(0.1)
    await app2.app.state.saga_recovery.resume_due()  # not found yet, still in grace: waits
    assert await order_status(clean_engine, order_id) == OrderStatus.PAYMENT_UNKNOWN

    await payments.client.post("/admin/deliver-late")
    assert await drive_recovery(app2, clean_engine, order_id) == OrderStatus.CONFIRMED
    assert (await payments.ledger())["charges"][order_id]["status"] == "succeeded"


async def test_provider_outage_keeps_holds_until_it_can_decide(
    clean_engine, make_replicas, payments
):
    def down(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused", request=request)

    dead = HttpPaymentGateway(httpx.AsyncClient(transport=httpx.MockTransport(down)), 0.2)
    await seed(clean_engine, NODES, [("A", "W1", 5, 0)])
    (cut_off,) = await make_replicas(1, gateway=dead)
    reservation_id = await held(cut_off, "r1")

    response = await checkout(cut_off, "c1", reservation_id=reservation_id)
    order_id = body(response)["order_id"]
    assert response.status_code == 202
    for _ in range(5):  # cannot reach the provider: must not guess either way
        await asyncio.sleep(0.06)
        await cut_off.app.state.saga_recovery.resume_due()
    assert await order_status(clean_engine, order_id) == OrderStatus.PAYMENT_UNKNOWN
    assert (await counters(clean_engine))[("A", "W1")]["reserved"] == 2

    (healthy,) = await make_replicas(1, gateway=payments.gateway)  # provider never saw it
    assert await drive_recovery(healthy, clean_engine, order_id) == OrderStatus.PAYMENT_FAILED
    assert (await counters(clean_engine))[("A", "W1")]["reserved"] == 0


async def test_replay_returns_identical_bytes(clean_engine, make_replicas, payments):
    await seed(clean_engine, NODES, [("A", "W1", 5, 0)])
    app1, app2 = await make_replicas(gateway=payments.gateway)
    reservation_id = await held(app1, "r1")

    first = await checkout(app1, "c1", reservation_id=reservation_id)
    again = await checkout(app2, "c1", reservation_id=reservation_id)
    other = await checkout(app2, "c1", token="tok_decline", reservation_id=reservation_id)

    assert (again.status_code, again.content) == (first.status_code, first.content)
    assert again.headers["Idempotent-Replayed"] == "true"
    assert other.status_code == 422
    assert body(other)["error"] == "IDEMPOTENCY_KEY_REUSED"
    assert len((await payments.ledger())["charges"]) == 1


async def test_concurrent_retries_charge_once(clean_engine, make_replicas, payments):
    await seed(clean_engine, NODES, [("A", "W1", 5, 0)])
    app1, app2 = await make_replicas(gateway=payments.gateway)
    reservation_id = await held(app1, "r1")

    responses = await asyncio.gather(
        *(checkout((app1, app2)[i % 2], "c1", reservation_id=reservation_id) for i in range(20))
    )

    assert {(r.status_code, r.content) for r in responses} == {(201, responses[0].content)}, (
        "every retry must see the one original answer"
    )
    assert len((await payments.ledger())["charges"]) == 1
    async with clean_engine.connect() as conn:
        assert await conn.scalar(text("SELECT count(*) FROM orders")) == 1


async def test_last_unit_checkout_race(clean_engine, make_replicas, payments):
    await seed(clean_engine, NODES, [("A", "W1", 1, 0)])
    replicas = await make_replicas(gateway=payments.gateway)

    responses = await asyncio.gather(
        *(
            checkout(replicas[i % 2], f"c{i}", lines=[{"sku": "A", "qty": 1}], ship_to=HOME)
            for i in range(40)
        )
    )

    codes = sorted(r.status_code for r in responses)
    assert codes == [201] + [409] * 39
    assert (await counters(clean_engine))[("A", "W1")] == {"on_hand": 1, "reserved": 0, "sold": 1}
    assert len((await payments.ledger())["charges"]) == 1  # losers were never charged
    await assert_ledger_matches_counters(clean_engine)


async def test_checkout_racing_expiry_has_one_winner(
    clean_engine, make_replicas, payments, sessions
):
    from app.infra.db.uow import UnitOfWork

    await seed(clean_engine, NODES, [("A", "W1", 100, 0)])
    app1, app2 = await make_replicas(gateway=payments.gateway)
    ids = [await held(app1, f"r{i}", qty=1) for i in range(30)]
    async with clean_engine.begin() as conn:
        await conn.execute(
            update(Reservation).values(expires_at=text("now() + interval '150 milliseconds'"))
        )
    await asyncio.sleep(0.12)

    async def sweep() -> None:
        for _ in range(20):
            await HoldExpiryService().expire_due(UnitOfWork(sessions))
            await asyncio.sleep(0.01)

    results = await asyncio.gather(
        sweep(),
        *(checkout((app1, app2)[i % 2], f"c{i}", reservation_id=rid) for i, rid in enumerate(ids)),
    )
    responses = results[1:]

    for rid, response in zip(ids, responses, strict=True):
        status = await reservation_status(clean_engine, rid)
        if response.status_code == 201:
            assert status == ReservationStatus.CONSUMED
        else:
            assert response.status_code == 409, response.text
            assert status == ReservationStatus.EXPIRED
    sold = sum(r.status_code == 201 for r in responses)
    assert (await counters(clean_engine))[("A", "W1")] == {
        "on_hand": 100,
        "reserved": 0,
        "sold": sold,
    }
    async with clean_engine.connect() as conn:
        orders = await conn.scalar(select(text("count(*)")).select_from(Order))
    assert orders == sold
    await assert_ledger_matches_counters(clean_engine)
