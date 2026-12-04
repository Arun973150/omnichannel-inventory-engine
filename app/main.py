import os
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager
from datetime import timedelta

import httpx
from fastapi import FastAPI

from app.allocation.branch_and_bound import BranchAndBoundAllocator
from app.api.errors import install_error_handlers
from app.api.middleware import RequestContext
from app.api.routes import checkout, health, inventory, reservations, stats
from app.config import Settings
from app.domain.ports import PaymentGateway
from app.faults import Faults
from app.infra.db.session import create_engine, create_session_factory
from app.infra.db.uow import UnitOfWork
from app.infra.payment_http import HttpPaymentGateway
from app.services.checkout import (
    CheckoutSaga,
    CheckoutService,
    SagaRecoveryService,
    SagaSettings,
)
from app.services.expiry import HoldExpiryService
from app.services.reservations import ReservationService
from app.services.sharding import HotSkuSharding
from app.tracing import configure_logging
from app.workers.runner import WorkerPool


def create_app(
    settings: Settings | None = None,
    *,
    payment_gateway: PaymentGateway | None = None,
    faults: Faults | None = None,
) -> FastAPI:
    """Composition root: builds infrastructure and services, then wires them in."""

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        resolved = settings or Settings.from_env()
        configure_logging(resolved.log_level)
        async with AsyncExitStack() as stack:
            engine = create_engine(resolved.database_url, pool_size=resolved.db_pool_size)
            stack.push_async_callback(engine.dispose)
            sessions = create_session_factory(engine)

            def uow() -> UnitOfWork:
                return UnitOfWork(sessions)

            gateway = payment_gateway
            if gateway is None:
                client = httpx.AsyncClient(base_url=resolved.payment_url)
                await stack.enter_async_context(client)
                gateway = HttpPaymentGateway(client, resolved.payment_timeout_seconds)

            saga_settings = SagaSettings(
                # One lease owner per process: a replica may run several workers.
                owner=f"{resolved.instance_id}:{os.getpid()}",
                lease=timedelta(seconds=resolved.lease_ttl_seconds),
                unknown_grace=timedelta(seconds=resolved.unknown_grace_seconds),
                retry_delay=timedelta(seconds=resolved.saga_retry_seconds),
            )
            reservation_service = ReservationService(
                BranchAndBoundAllocator(budget_ms=resolved.allocation_budget_ms),
                timedelta(seconds=resolved.hold_ttl_seconds),
            )
            saga = CheckoutSaga(
                uow,
                gateway,
                checkout.present_checkout,
                saga_settings,
                faults or Faults.from_env(),
            )

            app.state.settings = resolved
            app.state.engine = engine
            app.state.sessions = sessions
            app.state.reservation_service = reservation_service
            app.state.checkout_service = CheckoutService(reservation_service, saga_settings)
            app.state.checkout_saga = saga
            app.state.saga_recovery = SagaRecoveryService(uow, saga, saga_settings)
            app.state.hold_expiry = HoldExpiryService()
            app.state.sharding = HotSkuSharding(
                uow,
                auto_shards=resolved.hot_sku_shards,
                holds_per_second=resolved.hot_sku_holds_per_second,
            )

            workers = WorkerPool()
            stack.push_async_callback(workers.stop)
            if resolved.workers_enabled:
                interval = resolved.sweep_interval_seconds
                workers.start(
                    "hold-expiry", lambda: app.state.hold_expiry.expire_due(uow()), interval
                )
                workers.start("saga-recovery", app.state.saga_recovery.resume_due, interval)
                workers.start("hot-sku-sharding", app.state.sharding.tick, interval)
            yield

    app = FastAPI(title="Omnichannel Inventory Engine", version="0.1.0", lifespan=lifespan)
    install_error_handlers(app)
    app.add_middleware(RequestContext)
    app.include_router(health.router)
    app.include_router(reservations.router)
    app.include_router(checkout.router)
    app.include_router(inventory.router)
    app.include_router(stats.router)
    return app


app = create_app()
