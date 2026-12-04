"""Request ids, Prometheus metrics, and following one order across replicas."""

import logging

import pytest
from prometheus_client import REGISTRY
from sqlalchemy import text

from app import metrics
from app.faults import Faults, SimulatedCrash
from app.infra.db.repositories import StatsRepository
from tests.integration.helpers import HOME, checkout, drive_recovery, reserve, seed


def sample(name: str, **labels: str) -> float:
    return REGISTRY.get_sample_value(name, labels) or 0.0


def metric_line(page: str, prefix: str) -> float:
    (line,) = [line for line in page.splitlines() if line.startswith(prefix)]
    return float(line.rsplit(" ", 1)[1])


async def test_every_response_carries_a_request_id(replicas) -> None:
    made = await replicas[0].get("/healthz")
    kept = await replicas[0].get("/healthz", headers={"X-Request-ID": "abc-123"})
    unsafe = await replicas[0].get("/healthz", headers={"X-Request-ID": "bad id\twith tab"})

    assert len(made.headers["X-Request-ID"]) == 32
    assert kept.headers["X-Request-ID"] == "abc-123"
    assert unsafe.headers["X-Request-ID"] not in ("bad id\twith tab", made.headers["X-Request-ID"])


async def test_requests_are_counted_by_route_template(clean_engine, replicas) -> None:
    labels = {"method": "GET", "route": "/inventory/{sku}", "status": "200"}
    before = sample("http_requests_total", **labels)

    await replicas[0].get("/inventory/A")
    await replicas[0].get("/inventory/B")
    await replicas[0].get("/no/such/path")

    assert sample("http_requests_total", **labels) == before + 2
    assert sample("http_requests_total", method="GET", route="unmatched", status="404") >= 1


async def test_metrics_report_system_gauges_and_payment_calls(
    clean_engine, make_replicas, payments
) -> None:
    await seed(clean_engine, {"W1": 10}, [("A", "W1", 10, 0)])
    (app1,) = await make_replicas(1, gateway=payments.gateway)
    approved_before = sample("payment_calls_total", op="charge", outcome="APPROVED")
    assert (await checkout(app1, "c1", lines=[{"sku": "A", "qty": 2}], ship_to=HOME)).is_success
    assert (await reserve(app1, "r2", {"A": 3})).status_code == 201

    response = await app1.get("/metrics")

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/plain")
    page = response.text
    assert metric_line(page, "inventory_stats_up ") == 1
    assert metric_line(page, 'inventory_units{state="reserved"}') == 3
    assert metric_line(page, 'inventory_units{state="sold"}') == 2
    assert metric_line(page, 'inventory_units{state="sellable"}') == 5
    assert metric_line(page, 'inventory_orders{status="CONFIRMED"}') == 1
    assert metric_line(page, 'inventory_reservations{status="HELD"}') == 1
    assert sample("payment_calls_total", op="charge", outcome="APPROVED") == approved_before + 1


async def test_metrics_still_answer_when_postgres_does_not(replicas, monkeypatch) -> None:
    async def down(self):
        raise ConnectionRefusedError("postgres is down")

    monkeypatch.setattr(StatsRepository, "snapshot", down)

    response = await replicas[0].get("/metrics")

    assert response.status_code == 200
    assert metric_line(response.text, "inventory_stats_up ") == 0
    assert "http_requests_total" in response.text


async def test_recovery_logs_under_the_request_that_started_the_order(
    clean_engine, make_replicas, payments, caplog
) -> None:
    await seed(clean_engine, {"W1": 10}, [("A", "W1", 5, 0)])
    crash = Faults({"after_charge"}, "raise")
    (crashing,) = await make_replicas(1, gateway=payments.gateway, faults=crash)
    (survivor,) = await make_replicas(1, gateway=payments.gateway)

    with pytest.raises(SimulatedCrash):
        await crashing.post(
            "/checkout",
            json={"lines": [{"sku": "A", "qty": 1}], "ship_to": HOME, "payment_token": "tok_ok"},
            headers={"Idempotency-Key": "c1", "X-Request-ID": "trace-42"},
        )
    async with clean_engine.connect() as conn:
        order_id, stored = (await conn.execute(text("SELECT id, request_id FROM orders"))).one()
    assert stored == "trace-42"

    with caplog.at_level(logging.INFO, logger="inventory"):
        await drive_recovery(survivor, clean_engine, order_id)

    steps = [r for r in caplog.records if str(order_id) in r.getMessage()]
    assert any("resuming" in r.getMessage() for r in steps)
    assert any("-> CONFIRMED" in r.getMessage() for r in steps)
    assert {r.request_id for r in steps} == {"trace-42"}


async def test_a_broken_metrics_store_does_not_fail_requests(replicas, monkeypatch) -> None:
    class Unwritable:
        def labels(self, *args: str) -> None:
            raise PermissionError("/tmp/metrics/counter_1.db")

    monkeypatch.setattr(metrics, "REQUESTS", Unwritable())

    assert (await replicas[0].get("/healthz")).status_code == 200
    assert (await replicas[0].get("/healthz")).status_code == 200
