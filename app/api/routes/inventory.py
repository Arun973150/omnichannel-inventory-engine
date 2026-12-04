from typing import Annotated

from fastapi import APIRouter, Path, Request

from app.api.deps import Uow
from app.api.schemas import PRINTABLE, ShardRequest, StockLevelOut
from app.domain.errors import NotFound

router = APIRouter(tags=["inventory"])

CodeParam = Annotated[str, Path(max_length=64, pattern=PRINTABLE)]


@router.get("/inventory/{sku}")
async def stock_levels(sku: CodeParam, uow: Uow) -> list[StockLevelOut]:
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
            shards=r.shards,
        )
        for r in rows
    ]


@router.put("/inventory/{sku}/{node_id}/shards", status_code=204)
async def shard_stock(
    sku: CodeParam, node_id: CodeParam, body: ShardRequest, request: Request
) -> None:
    """Split a hot (sku, node) row into shards by hand. Idempotent; never shrinks.

    The sharding worker does the same on its own for rows that take many holds.
    """
    if not await request.app.state.sharding.shard(sku, node_id, body.count):
        raise NotFound(f"no stock row for {sku} at {node_id}")
