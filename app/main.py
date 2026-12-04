from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api.routes import health
from app.config import Settings
from app.infra.db.session import create_engine, create_session_factory


def create_app(settings: Settings | None = None) -> FastAPI:
    """Composition root: builds infrastructure and wires it into the app."""

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        resolved = settings or Settings.from_env()
        engine = create_engine(resolved.database_url, pool_size=resolved.db_pool_size)
        app.state.settings = resolved
        app.state.engine = engine
        app.state.sessions = create_session_factory(engine)
        try:
            yield
        finally:
            await engine.dispose()

    app = FastAPI(title="Omnichannel Inventory Engine", version="0.1.0", lifespan=lifespan)
    app.include_router(health.router)
    return app


app = create_app()
