"""Checkout saga: confirm reservation -> charge -> allocate -> confirm.

The order row is the persisted saga state. Two rules keep it correct when
replicas crash or run the same order twice:

* Safety comes from guarded transitions: every step locks the order row and
  only acts if the status is still what it expects, so a step can never take
  effect twice. Payment calls are keyed by order id, so a repeated charge is
  answered by the provider instead of charging again.
* Liveness comes from leases: an unfinished order whose lease ran out (owner
  crashed, or the order was parked to retry) is picked up by the recovery
  worker on any replica.
"""

import asyncio
import logging
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import timedelta

from app.domain.enums import (
    ChargeResult,
    ChargeState,
    LedgerReason,
    OrderStatus,
    ReservationStatus,
)
from app.domain.errors import NotFound, ReservationNotActive
from app.domain.order_status import TERMINAL
from app.domain.ports import PaymentGateway
from app.faults import Faults
from app.infra.db.repositories import ShipmentRow
from app.infra.db.tables import Order
from app.infra.db.uow import UnitOfWork
from app.services.reservations import ReservationService, ReserveCommand
from app.tracing import bind_request_id, current_request_id

UowFactory = Callable[[], UnitOfWork]

log = logging.getLogger("inventory.checkout")


@dataclass(frozen=True, slots=True)
class CheckoutCommand:
    reservation_id: uuid.UUID | None
    reserve: ReserveCommand | None
    payment_token: str | None = None


@dataclass(frozen=True, slots=True)
class OrderView:
    order_id: uuid.UUID
    reservation_id: uuid.UUID
    status: OrderStatus
    amount_minor: int
    shipments: tuple[ShipmentRow, ...]


# Turns an order into the (status code, body) stored for idempotent replay.
Presenter = Callable[[OrderView], tuple[int, str]]


@dataclass(frozen=True, slots=True)
class SagaSettings:
    owner: str
    lease: timedelta = timedelta(seconds=15)
    unknown_grace: timedelta = timedelta(seconds=10)
    retry_delay: timedelta = timedelta(seconds=2)


async def load_view(uow: UnitOfWork, order: Order) -> OrderView:
    return OrderView(
        order_id=order.id,
        reservation_id=order.reservation_id,
        status=order.status,
        amount_minor=order.amount_minor,
        shipments=tuple(await uow.orders.shipments(order.id)),
    )


@dataclass(frozen=True, slots=True)
class StartedOrder:
    order_id: uuid.UUID
    amount_minor: int


Answer = tuple[int, str]


@dataclass(slots=True)
class _Run:
    """Per-call scratch: the answer this call stored for the client, if any."""

    answer: Answer | None = None


class CheckoutService:
    """Step 1, in the caller's transaction: pin the reservation and create the order."""

    def __init__(self, reservations: ReservationService, settings: SagaSettings) -> None:
        self._reservations = reservations
        self._settings = settings

    async def start(
        self, uow: UnitOfWork, cmd: CheckoutCommand, *, endpoint: str, key: str
    ) -> StartedOrder:
        reservation_id = cmd.reservation_id
        if cmd.reserve is not None:
            reservation_id = (await self._reservations.reserve(uow, cmd.reserve)).reservation_id
        assert reservation_id is not None

        if not await uow.reservations.start_checkout(reservation_id):
            if not await uow.reservations.exists(reservation_id):
                raise NotFound(f"reservation {reservation_id} not found")
            raise ReservationNotActive(f"reservation {reservation_id} is no longer held")

        amount = await uow.reservations.amount_minor(reservation_id)
        order_id = uuid.uuid4()
        await uow.orders.create(
            order_id,
            reservation_id=reservation_id,
            amount_minor=amount,
            owner=self._settings.owner,
            lease=self._settings.lease,
            request_id=current_request_id(),
        )
        await uow.idempotency.attach_order(endpoint, key, order_id)
        return StartedOrder(order_id, amount)


class CheckoutSaga:
    def __init__(
        self,
        uow: UowFactory,
        gateway: PaymentGateway,
        presenter: Presenter,
        settings: SagaSettings,
        faults: Faults,
    ) -> None:
        self._uow = uow
        self._gateway = gateway
        self._present = presenter
        self._settings = settings
        self._faults = faults

    # Entry points -----------------------------------------------------------

    async def run_new(self, started: StartedOrder, payment_token: str | None) -> Answer | None:
        """Called by the request that created the order (it already holds the lease).

        Returns the answer this call stored for the idempotency key, so the
        request can reply without reading it back.
        """
        run = _Run()
        self._faults.crash_point("after_checkout_start")
        if await self._charge(started, payment_token, run):
            await self._advance(started.order_id, run)
        return run.answer

    async def resume(self, order_id: uuid.UUID) -> None:
        """Called by the recovery worker for an order whose lease ran out."""
        run = _Run()
        async with self._uow() as uow:
            order = await uow.orders.lock(order_id)
            if order is not None:
                # Each resume runs in its own task, so this tags only its own logs.
                bind_request_id(order.request_id)
                log.info("resuming order %s from %s", order_id, order.status)
            if order is not None and order.status == OrderStatus.PAYMENT_PENDING:
                # The owner died mid-charge: we cannot know if the charge was sent.
                await uow.orders.transition(
                    order, OrderStatus.PAYMENT_UNKNOWN, {"reason": "owner_lost"}
                )
                await self._answer(uow, order, run)
                await uow.commit()
        await self._advance(order_id, run)

    # Steps ------------------------------------------------------------------

    async def _advance(self, order_id: uuid.UUID, run: _Run) -> None:
        while True:
            async with self._uow() as uow:
                order = await uow.orders.get(order_id)
            if order is None or order.status in TERMINAL:
                return
            if order.status == OrderStatus.PAYMENT_UNKNOWN:
                progressed = await self._reconcile(order, run)
            elif order.status == OrderStatus.PAID:
                progressed = await self._allocate(order_id, run)
            else:
                return
            if not progressed:
                return

    async def _charge(self, started: StartedOrder, token: str | None, run: _Run) -> bool:
        """Charge, then record the outcome. True means "look at the order again"."""
        order_id = started.order_id
        result = await self._gateway.charge(str(order_id), started.amount_minor, token)
        self._faults.crash_point("after_charge")

        if result == ChargeResult.DECLINED:
            await self._fail(order_id, OrderStatus.PAYMENT_DECLINED, run)
            return False
        async with self._uow() as uow:
            order = await uow.orders.lock(order_id)
            if order is None or order.status != OrderStatus.PAYMENT_PENDING:
                return True  # someone else moved it on; let _advance look
            if result == ChargeResult.APPROVED:
                await uow.orders.transition(order, OrderStatus.PAID)
                await uow.commit()
                self._faults.crash_point("after_paid")
                return True
            # Timeout or provider error: neither success nor failure. Keep the
            # stock held, answer 202 and let the reconciler find out.
            await uow.orders.transition(order, OrderStatus.PAYMENT_UNKNOWN, {"charge": "unknown"})
            await self._answer(uow, order, run)
            await uow.orders.park(order_id, self._settings.retry_delay)
            await uow.commit()
            return False

    async def _reconcile(self, order: Order, run: _Run) -> bool:
        key = str(order.id)
        state = await self._gateway.lookup(key)
        if state == ChargeState.NOT_FOUND:
            async with self._uow() as uow:
                age = await uow.orders.age_seconds(order)
            if age < self._settings.unknown_grace.total_seconds():
                return await self._park(order.id)  # the charge may still be in flight
            # Fence the key: after this a late charge is refused by the provider.
            state = await self._gateway.void(key)

        if state == ChargeState.CHARGED:
            async with self._uow() as uow:
                locked = await uow.orders.lock(order.id)
                if locked is not None and locked.status == OrderStatus.PAYMENT_UNKNOWN:
                    await uow.orders.transition(locked, OrderStatus.PAID, {"reconciled": "charged"})
                    await uow.commit()
            return True
        if state == ChargeState.DECLINED:
            await self._fail(order.id, OrderStatus.PAYMENT_DECLINED, run)
            return False
        if state == ChargeState.NOT_CHARGED:
            await self._fail(order.id, OrderStatus.PAYMENT_FAILED, run)
            return False
        return await self._park(order.id)  # provider unreachable: try again later

    async def _allocate(self, order_id: uuid.UUID, run: _Run) -> bool:
        """Turn the pinned holds into sales and shipments. Cannot run out of stock:
        the units have been reserved for this order since the cart was held."""
        async with self._uow() as uow:
            order = await uow.orders.lock(order_id)
            if order is None or order.status != OrderStatus.PAID:
                return True
            lines = await uow.reservations.fulfilment_lines(order.reservation_id)
            for line in lines:  # already in (sku, node) lock order
                await uow.stock.commit_sale(
                    line.sku, line.node_id, line.shard, line.qty, str(order_id)
                )

            by_node: dict[str, ShipmentRow] = {}
            for line in lines:
                row = by_node.setdefault(
                    line.node_id, ShipmentRow(line.node_id, line.distance_km, {})
                )
                row.lines[line.sku] = line.qty  # type: ignore[index]
            shipments = sorted(by_node.values(), key=lambda s: (s.distance_km, s.node_id))
            await uow.orders.add_shipments(order_id, shipments)

            await uow.reservations.set_status(order.reservation_id, ReservationStatus.CONSUMED)
            await uow.orders.transition(order, OrderStatus.CONFIRMED)
            await self._answer(uow, order, run, tuple(shipments))
            await uow.commit()
        return False

    async def _fail(self, order_id: uuid.UUID, status: OrderStatus, run: _Run) -> None:
        """Compensate: give the held units back and close the order."""
        async with self._uow() as uow:
            order = await uow.orders.lock(order_id)
            if order is None or order.status not in (
                OrderStatus.PAYMENT_PENDING,
                OrderStatus.PAYMENT_UNKNOWN,
            ):
                return
            for line in await uow.reservations.fulfilment_lines(order.reservation_id):
                await uow.stock.release(
                    line.sku,
                    line.node_id,
                    line.shard,
                    line.qty,
                    LedgerReason.RELEASE,
                    str(order_id),
                )
            await uow.reservations.set_status(order.reservation_id, ReservationStatus.RELEASED)
            await uow.orders.transition(order, status)
            await self._answer(uow, order, run)
            await uow.commit()

    async def _park(self, order_id: uuid.UUID) -> bool:
        async with self._uow() as uow:
            await uow.orders.park(order_id, self._settings.retry_delay)
            await uow.commit()
        return False

    async def _answer(
        self,
        uow: UnitOfWork,
        order: Order,
        run: _Run,
        shipments: tuple[ShipmentRow, ...] = (),
    ) -> None:
        """Store the client's answer if none is stored yet. Built from memory: the
        caller just wrote everything it contains."""
        view = OrderView(
            order.id, order.reservation_id, order.status, order.amount_minor, shipments
        )
        status_code, body = self._present(view)
        if await uow.idempotency.answer_for_order(order.id, status_code=status_code, body=body):
            run.answer = (status_code, body)


class SagaRecoveryService:
    """Finds unfinished sagas whose lease ran out and drives them to the end."""

    def __init__(
        self, uow: UowFactory, saga: CheckoutSaga, settings: SagaSettings, batch_size: int = 10
    ) -> None:
        self._uow = uow
        self._saga = saga
        self._settings = settings
        self._batch_size = batch_size

    async def resume_due(self) -> int:
        async with self._uow() as uow:
            due = await uow.orders.lock_due(self._batch_size)
            for order_id in due:
                await uow.orders.claim_lease(order_id, self._settings.owner, self._settings.lease)
            await uow.commit()
        results = await asyncio.gather(
            *(self._saga.resume(order_id) for order_id in due), return_exceptions=True
        )
        for order_id, result in zip(due, results, strict=True):
            if isinstance(result, Exception):
                log.error("resuming order %s failed: %r", order_id, result)
        return len(due)
