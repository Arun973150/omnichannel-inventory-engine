from fastapi import APIRouter

from app.api.deps import Uow
from app.api.schemas import StockLevelOut

router = APIRouter(tags=["inventory"])


@router.get("/inventory/{sku}")
async def stock_levels(sku: str, uow: Uow) -> list[StockLevelOut]:
    async with uow:
        rows = await uow.stock.levels(sku)
    return [
        StockLevelOut(
            node=r.node_id,
            on_hand=r.on_hand,
            safety_stock=r.safety_stock,
            reserved=r.reserved,
            sold=r.sold,
            sellable=r.sellable,
        )
        for r in rows
    ]
