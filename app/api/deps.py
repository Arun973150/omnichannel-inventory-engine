"""FastAPI dependency wiring. Concrete objects are built once in app.main."""

from typing import Annotated

from fastapi import Depends, Header, Request

from app.infra.db.uow import UnitOfWork
from app.services.reservations import ReservationService


def get_uow(request: Request) -> UnitOfWork:
    return UnitOfWork(request.app.state.sessions)


def get_reservation_service(request: Request) -> ReservationService:
    return request.app.state.reservation_service


Uow = Annotated[UnitOfWork, Depends(get_uow)]
Reservations = Annotated[ReservationService, Depends(get_reservation_service)]
IdempotencyKey = Annotated[str, Header(alias="Idempotency-Key", min_length=1, max_length=255)]
