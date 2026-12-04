"""One read-only snapshot of the whole system, whichever replica answers."""

from dataclasses import asdict

from fastapi import APIRouter, Request

from app.api.deps import Uow
from app.api.schemas import StatsOut, StockTotalsOut

router = APIRouter(tags=["ops"])


@router.get("/stats")
async def stats(uow: Uow, request: Request) -> StatsOut:
    """Units held and sold, reservations and orders by status, overdue holds.

    Handy during a chaos run: kill a replica and watch `reserved` fall to 0.
    """
    async with uow:
        stock = await uow.stats.stock()
        reservations = await uow.stats.reservations()
        orders = await uow.stats.orders()
        overdue = await uow.stats.holds_overdue()
    return StatsOut(
        instance=request.app.state.settings.instance_id,
        stock=StockTotalsOut(**asdict(stock)),
        reservations=reservations,
        orders=orders,
        holds_overdue=overdue,
    )
