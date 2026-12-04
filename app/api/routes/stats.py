"""Read-only views of the whole system, whichever replica answers."""

from dataclasses import asdict

from fastapi import APIRouter, Request, Response
from sqlalchemy.exc import SQLAlchemyError

from app import metrics as prom
from app.api.deps import Uow
from app.api.schemas import StatsOut, StockTotalsOut

router = APIRouter(tags=["ops"])


@router.get("/stats")
async def stats(uow: Uow, request: Request) -> StatsOut:
    """Units held and sold, reservations and orders by status, overdue holds.

    Handy during a chaos run: kill a replica and watch `reserved` fall to 0.
    """
    async with uow:
        snapshot = await uow.stats.snapshot()
    return StatsOut(
        instance=request.app.state.settings.instance_id,
        stock=StockTotalsOut(**asdict(snapshot.stock)),
        reservations=snapshot.reservations,
        orders=snapshot.orders,
        holds_overdue=snapshot.holds_overdue,
    )


@router.get("/metrics", include_in_schema=False)
async def metrics(uow: Uow) -> Response:
    """Prometheus text format. Still answers, with inventory_stats_up 0, if Postgres is down."""
    try:
        async with uow:
            snapshot = await uow.stats.snapshot()
    except (SQLAlchemyError, OSError):
        snapshot = None
    return Response(prom.render(snapshot), media_type=prom.CONTENT_TYPE)
