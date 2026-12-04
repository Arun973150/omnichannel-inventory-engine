"""Prometheus metrics, served at GET /metrics.

Process metrics (requests, payment calls, worker runs) are counted in each
uvicorn worker. With PROMETHEUS_MULTIPROC_DIR set, /metrics adds up every
worker of the replica, so scrape each replica on its own port.

System gauges (units held, orders by status) are read from Postgres at scrape
time, so every replica reports the same values: aggregate them with max().

Recording never raises: a broken metrics directory must not fail a request.
"""

import logging
import os
from collections.abc import Callable, Iterator, Mapping
from functools import wraps
from typing import Any

from prometheus_client import (
    CONTENT_TYPE_LATEST,
    REGISTRY,
    CollectorRegistry,
    Counter,
    Histogram,
    generate_latest,
)
from prometheus_client.core import GaugeMetricFamily, Metric
from prometheus_client.multiprocess import MultiProcessCollector

from app.infra.db.repositories import SystemStats

log = logging.getLogger("inventory.metrics")

CONTENT_TYPE = CONTENT_TYPE_LATEST

REQUESTS = Counter("http_requests_total", "HTTP requests answered.", ["method", "route", "status"])
REQUEST_SECONDS = Histogram(
    "http_request_duration_seconds",
    "Time to answer an HTTP request.",
    ["method", "route"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10),
)
PAYMENT_CALLS = Counter(
    "payment_calls_total", "Calls to the payment provider, by outcome.", ["op", "outcome"]
)
PAYMENT_SECONDS = Histogram(
    "payment_call_duration_seconds",
    "Time spent waiting on the payment provider.",
    ["op"],
    buckets=(0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5),
)
WORKER_ITEMS = Counter("worker_items_total", "Items a background worker handled.", ["worker"])
WORKER_ERRORS = Counter("worker_errors_total", "Background worker runs that failed.", ["worker"])


def _never_raise[**P](record: Callable[P, None]) -> Callable[P, None]:
    failed = False

    @wraps(record)
    def guarded(*args: P.args, **kwargs: P.kwargs) -> None:
        nonlocal failed
        try:
            record(*args, **kwargs)
        except Exception:
            if not failed:  # once, not on every request
                failed = True
                log.exception("recording metrics failed; serving without them")

    return guarded


@_never_raise
def record_request(method: str, route: str, status: int, seconds: float) -> None:
    REQUESTS.labels(method, route, str(status)).inc()
    REQUEST_SECONDS.labels(method, route).observe(seconds)


@_never_raise
def record_payment(op: str, outcome: str, seconds: float) -> None:
    PAYMENT_CALLS.labels(op, outcome).inc()
    PAYMENT_SECONDS.labels(op).observe(seconds)


@_never_raise
def record_worker(worker: str, items: int, *, failed: bool = False) -> None:
    WORKER_ITEMS.labels(worker).inc(items)
    if failed:
        WORKER_ERRORS.labels(worker).inc()


class _Forward:
    def __init__(self, source: CollectorRegistry) -> None:
        self._source = source

    def collect(self) -> Iterator[Metric]:
        return self._source.collect()


class _System:
    """Gauges from one stats snapshot; `stats` None means Postgres did not answer."""

    def __init__(self, stats: SystemStats | None) -> None:
        self._stats = stats

    def collect(self) -> Iterator[Metric]:
        up = GaugeMetricFamily("inventory_stats_up", "1 if Postgres answered the stats query.")
        up.add_metric([], 0 if self._stats is None else 1)
        yield up
        if self._stats is None:
            return
        stock = self._stats.stock
        units = GaugeMetricFamily(
            "inventory_units", "Units across all nodes, by state.", None, ["state"]
        )
        for state in ("on_hand", "safety_stock", "reserved", "sold", "sellable"):
            units.add_metric([state], getattr(stock, state))
        yield units
        sharded = GaugeMetricFamily("inventory_sharded_rows", "(sku, node) rows split into shards.")
        sharded.add_metric([], stock.sharded_rows)
        yield sharded
        yield _by_status(
            "inventory_reservations", "Reservations by status.", self._stats.reservations
        )
        yield _by_status("inventory_orders", "Orders by saga status.", self._stats.orders)
        overdue = GaugeMetricFamily(
            "inventory_holds_overdue", "Holds past expiry the sweeper has not released yet."
        )
        overdue.add_metric([], self._stats.holds_overdue)
        yield overdue


def _by_status(name: str, doc: str, counts: Mapping[Any, int]) -> GaugeMetricFamily:
    family = GaugeMetricFamily(name, doc, None, ["status"])
    for status, n in counts.items():
        family.add_metric([str(status)], n)
    return family


def render(stats: SystemStats | None) -> bytes:
    registry = CollectorRegistry()
    if os.environ.get("PROMETHEUS_MULTIPROC_DIR"):
        MultiProcessCollector(registry)
    else:
        registry.register(_Forward(REGISTRY))
    registry.register(_System(stats))
    return generate_latest(registry)
