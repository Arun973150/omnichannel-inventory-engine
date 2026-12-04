from typing import Annotated

from fastapi import APIRouter, Path, Request, Response
from pydantic import BaseModel

from app.api.deps import IdempotencyKey, Uow
from app.api.idempotency import run_idempotent
from app.api.schemas import PRINTABLE, ShardRequest, ShardsOut, StockLevelOut
from app.domain.errors import NotFound
from app.infra.db.uow import UnitOfWork
from app.services.sharding import MAX_SHARDS

router = APIRouter(tags=["inventory"])

CodeParam = Annotated[str, Path(max_length=64, pattern=PRINTABLE)]

SHARD_ENDPOINT = "PUT /inventory/shards"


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


@router.put("/inventory/{sku}/{node_id}/shards")
async def shard_stock(
    sku: CodeParam,
    node_id: CodeParam,
    body: ShardRequest,
    idempotency_key: IdempotencyKey,
    uow: Uow,
    request: Request,
) -> Response:
    """Split a hot (sku, node) row into shards by hand. Never shrinks.

    The sharding worker does the same on its own for rows that take many holds.
    """
    command = ShardsOut(sku=sku, node=node_id, shards=body.count)

    async def action(tx: UnitOfWork) -> tuple[int, BaseModel]:
        if not await tx.stock.add_shards(sku, node_id, min(body.count, MAX_SHARDS)):
            raise NotFound(f"no stock row for {sku} at {node_id}")
        return 200, command

    response = await run_idempotent(uow, SHARD_ENDPOINT, idempotency_key, command, action)
    if response.status_code == 200:
        await request.app.state.sharding.rebalance()  # hand the new shards their units
    return response
