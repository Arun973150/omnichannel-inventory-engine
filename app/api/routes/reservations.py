import uuid
from typing import Any

from fastapi import APIRouter, Response
from pydantic import BaseModel

from app.api.deps import IdempotencyKey, Reservations, Uow
from app.api.idempotency import run_idempotent
from app.api.schemas import (
    ErrorResponse,
    HoldOut,
    ReservationRequest,
    ReservationResponse,
    ReservationView,
)
from app.domain.errors import NotFound
from app.infra.db.uow import UnitOfWork

router = APIRouter(tags=["reservations"])

CREATE_ENDPOINT = "POST /reservations"


@router.post(
    "/reservations",
    status_code=201,
    response_model=ReservationResponse,
    responses={409: {"model": ErrorResponse}, 422: {"model": ErrorResponse}},
)
async def create_reservation(
    body: ReservationRequest, idempotency_key: IdempotencyKey, uow: Uow, service: Reservations
) -> Response:
    async def action(tx: UnitOfWork) -> tuple[int, BaseModel]:
        result = await service.reserve(tx, body.to_command())
        return 201, ReservationResponse.of(result)

    return await run_idempotent(uow, CREATE_ENDPOINT, idempotency_key, body, action)


@router.get("/reservations/{reservation_id}", responses={404: {"model": ErrorResponse}})
async def get_reservation(reservation_id: uuid.UUID, uow: Uow) -> ReservationView:
    async with uow:
        reservation = await uow.reservations.get(reservation_id)
        if reservation is None:
            raise NotFound(f"reservation {reservation_id} not found")
        return ReservationView(
            reservation_id=reservation.id,
            status=reservation.status,
            expires_at=reservation.expires_at,
            holds=[HoldOut(sku=x.sku, node=x.node_id, qty=x.qty) for x in reservation.lines],
        )


@router.get("/reservations/{reservation_id}/explain", responses={404: {"model": ErrorResponse}})
async def explain_reservation(reservation_id: uuid.UUID, uow: Uow) -> dict[str, Any]:
    """Why each node was chosen, and what the greedy baseline would have done."""
    async with uow:
        reservation = await uow.reservations.get(reservation_id)
        if reservation is None:
            raise NotFound(f"reservation {reservation_id} not found")
        return reservation.explanation
