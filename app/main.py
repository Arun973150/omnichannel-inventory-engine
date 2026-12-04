from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import timedelta

from fastapi import FastAPI

from app.allocation.branch_and_bound import BranchAndBoundAllocator
from app.api.errors import install_error_handlers
from app.api.routes import health, inventory, reservations
from app.config import Settings
from app.infra.db.session import create_engine, create_session_factory
from app.infra.db.uow import UnitOfWork
from app.services.expiry import HoldExpiryService
from app.services.reservations import ReservationService
from app.workers.runner import WorkerPool


def create_app(settings: Settings | None = None) -> FastAPI:
    """Composition root: builds infrastructure and services, then wires them in."""

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        resolved = settings or Settings.from_env()
        engine = create_engine(resolved.database_url, pool_size=resolved.db_pool_size)
        allocator = BranchAndBoundAllocator(budget_ms=resolved.allocation_budget_ms)

        app.state.settings = resolved
        app.state.engine = engine
        app.state.sessions = create_session_factory(engine)
        app.state.reservation_service = ReservationService(
            allocator, timedelta(seconds=resolved.hold_ttl_seconds)
        )

        def uow() -> UnitOfWork:
            return UnitOfWork(app.state.sessions)

        workers = WorkerPool()
        if resolved.workers_enabled:
            expiry = HoldExpiryService()
            workers.start(
                "hold-expiry", lambda: expiry.expire_due(uow()), resolved.sweep_interval_seconds
            )
        try:
            yield
        finally:
            await workers.stop()
            await engine.dispose()

    app = FastAPI(title="Omnichannel Inventory Engine", version="0.1.0", lifespan=lifespan)
    install_error_handlers(app)
    app.include_router(health.router)
    app.include_router(reservations.router)
    app.include_router(inventory.router)
    return app


app = create_app()
