import logging
import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, Request, Response

from app.api.deps import IdempotencyKey, Uow
from app.api.errors import to_http
from app.api.idempotency import (
    error_response,
    json_response,
    request_hash,
    wait_for_answer,
)
from app.api.schemas import CheckoutRequest, ErrorResponse, OrderResponse
from app.domain.enums import OrderStatus
from app.domain.errors import DomainError, IdempotencyKeyReused, NotFound
from app.services.checkout import (
    CheckoutSaga,
    CheckoutService,
    OrderView,
    StartedOrder,
    load_view,
)

router = APIRouter(tags=["checkout"])
log = logging.getLogger("inventory.api")

ENDPOINT = "POST /checkout"

STATUS_CODES = {
    OrderStatus.CONFIRMED: 201,
    OrderStatus.PAYMENT_UNKNOWN: 202,
    OrderStatus.PAYMENT_DECLINED: 402,
    OrderStatus.PAYMENT_FAILED: 402,
}


def present_checkout(view: OrderView) -> tuple[int, str]:
    """The answer stored for a checkout key once the saga can give one."""
    return STATUS_CODES[view.status], OrderResponse.of(view).model_dump_json()


def _service(request: Request) -> CheckoutService:
    return request.app.state.checkout_service


def _saga(request: Request) -> CheckoutSaga:
    return request.app.state.checkout_saga


@router.post(
    "/checkout",
    status_code=201,
    response_model=OrderResponse,
    responses={
        202: {"model": OrderResponse, "description": "payment outcome unknown, reconciling"},
        402: {"model": OrderResponse, "description": "payment declined or voided"},
        409: {"model": ErrorResponse},
        422: {"model": ErrorResponse},
    },
)
async def checkout(
    body: CheckoutRequest,
    idempotency_key: IdempotencyKey,
    request: Request,
    uow: Uow,
    service: Annotated[CheckoutService, Depends(_service)],
    saga: Annotated[CheckoutSaga, Depends(_saga)],
) -> Response:
    fingerprint = request_hash(body)
    started: StartedOrder | None = None
    async with uow:
        existing = await uow.idempotency.claim(ENDPOINT, idempotency_key, fingerprint)
        if existing is not None and existing.request_hash != fingerprint:
            return error_response(IdempotencyKeyReused())
        if existing is None:
            try:
                async with uow.savepoint():
                    started = await service.start(
                        uow, body.to_command(), endpoint=ENDPOINT, key=idempotency_key
                    )
            except DomainError as exc:
                status, error = to_http(exc)
                payload = error.model_dump_json()
                await uow.idempotency.complete(
                    ENDPOINT, idempotency_key, status_code=status, body=payload
                )
                await uow.commit()
                return json_response(status, payload)
            await uow.commit()

    if started is not None:
        try:
            answer = await saga.run_new(started, body.payment_token)
        except Exception:
            log.exception("checkout %s stopped early; recovery will finish it", started.order_id)
        else:
            if answer is not None:  # this call stored the answer: no need to read it back
                return json_response(*answer)

    return await wait_for_answer(
        request.app.state.sessions,
        ENDPOINT,
        idempotency_key,
        timeout_s=request.app.state.settings.checkout_wait_seconds,
        replayed=started is None,
    )


@router.get("/orders/{order_id}", responses={404: {"model": ErrorResponse}})
async def get_order(order_id: uuid.UUID, uow: Uow) -> OrderResponse:
    async with uow:
        order = await uow.orders.get(order_id)
        if order is None:
            raise NotFound(f"order {order_id} not found")
        return OrderResponse.of(await load_view(uow, order))
