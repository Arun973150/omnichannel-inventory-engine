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
from collections import defaultdict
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
from app.domain.geo import haversine_km
from app.domain.order_status import TERMINAL
from app.domain.ports import PaymentGateway
from app.faults import Faults
from app.infra.db.repositories import ShipmentRow
from app.infra.db.tables import Order
from app.infra.db.uow import UnitOfWork
from app.services.reservations import ReservationService, ReserveCommand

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


class CheckoutService:
    """Step 1, in the caller's transaction: pin the reservation and create the order."""

    def __init__(self, reservations: ReservationService, settings: SagaSettings) -> None:
        self._reservations = reservations
        self._settings = settings

    async def start(
        self, uow: UnitOfWork, cmd: CheckoutCommand, *, endpoint: str, key: str
    ) -> uuid.UUID:
        reservation_id = cmd.reservation_id
        if cmd.reserve is not None:
            reservation_id = (await self._reservations.reserve(uow, cmd.reserve)).reservation_id
        assert reservation_id is not None

        reservation = await uow.reservations.start_checkout(reservation_id)
        if reservation is None:
            if await uow.reservations.get(reservation_id) is None:
                raise NotFound(f"reservation {reservation_id} not found")
            raise ReservationNotActive(f"reservation {reservation_id} is no longer held")

        prices = await uow.stock.prices({line.sku for line in reservation.lines})
        amount = sum(prices[line.sku] * line.qty for line in reservation.lines)
        order_id = uuid.uuid4()
        await uow.orders.create(
            order_id,
            reservation_id=reservation_id,
            amount_minor=amount,
            owner=self._settings.owner,
            lease=self._settings.lease,
        )
        await uow.idempotency.attach_order(endpoint, key, order_id)
        return order_id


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

    async def run_new(self, order_id: uuid.UUID, payment_token: str | None) -> None:
        """Called by the request that created the order (it already holds the lease)."""
        self._faults.crash_point("after_checkout_start")
        if await self._charge(order_id, payment_token):
            await self._advance(order_id)

    async def resume(self, order_id: uuid.UUID) -> None:
        """Called by the recovery worker for an order whose lease ran out."""
        async with self._uow() as uow:
            order = await uow.orders.lock(order_id)
            if order is not None and order.status == OrderStatus.PAYMENT_PENDING:
                # The owner died mid-charge: we cannot know if the charge was sent.
                await uow.orders.transition(
                    order, OrderStatus.PAYMENT_UNKNOWN, {"reason": "owner_lost"}
                )
                await self._answer(uow, order)
                await uow.commit()
        await self._advance(order_id)

    # Steps ------------------------------------------------------------------

    async def _advance(self, order_id: uuid.UUID) -> None:
        while True:
            async with self._uow() as uow:
                order = await uow.orders.get(order_id)
            if order is None or order.status in TERMINAL:
                return
            if order.status == OrderStatus.PAYMENT_UNKNOWN:
                progressed = await self._reconcile(order)
            elif order.status == OrderStatus.PAID:
                progressed = await self._allocate(order_id)
            else:
                return
            if not progressed:
                return

    async def _charge(self, order_id: uuid.UUID, token: str | None) -> bool:
        async with self._uow() as uow:
            order = await uow.orders.get(order_id)
        if order is None or order.status != OrderStatus.PAYMENT_PENDING:
            return order is not None

        result = await self._gateway.charge(str(order_id), order.amount_minor, token)
        self._faults.crash_point("after_charge")

        if result == ChargeResult.DECLINED:
            await self._fail(order_id, OrderStatus.PAYMENT_DECLINED)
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
            await self._answer(uow, order)
            await uow.orders.park(order_id, self._settings.retry_delay)
            await uow.commit()
            return False

    async def _reconcile(self, order: Order) -> bool:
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
            await self._fail(order.id, OrderStatus.PAYMENT_DECLINED)
            return False
        if state == ChargeState.NOT_CHARGED:
            await self._fail(order.id, OrderStatus.PAYMENT_FAILED)
            return False
        return await self._park(order.id)  # provider unreachable: try again later

    async def _allocate(self, order_id: uuid.UUID) -> bool:
        """Turn the pinned holds into sales and shipments. Cannot run out of stock:
        the units have been reserved for this order since the cart was held."""
        async with self._uow() as uow:
            order = await uow.orders.lock(order_id)
            if order is None or order.status != OrderStatus.PAID:
                return True
            reservation = await uow.reservations.get(order.reservation_id)
            assert reservation is not None
            lines = sorted(reservation.lines, key=lambda line: (line.sku, line.node_id))
            for line in lines:
                await uow.stock.commit_sale(line.sku, line.node_id, line.qty, str(order_id))

            by_node: dict[str, dict[str, int]] = defaultdict(dict)
            for line in lines:
                by_node[line.node_id][line.sku] = line.qty
            locations = await uow.stock.node_locations(by_node.keys())
            for node_id, node_lines in by_node.items():
                lat, lon = locations[node_id]
                distance = haversine_km(reservation.ship_lat, reservation.ship_lon, lat, lon)
                await uow.orders.add_shipment(order_id, node_id, distance, node_lines)

            await uow.reservations.set_status(reservation.id, ReservationStatus.CONSUMED)
            await uow.orders.transition(order, OrderStatus.CONFIRMED)
            await self._answer(uow, order)
            await uow.commit()
        return False

    async def _fail(self, order_id: uuid.UUID, status: OrderStatus) -> None:
        """Compensate: give the held units back and close the order."""
        async with self._uow() as uow:
            order = await uow.orders.lock(order_id)
            if order is None or order.status not in (
                OrderStatus.PAYMENT_PENDING,
                OrderStatus.PAYMENT_UNKNOWN,
            ):
                return
            reservation = await uow.reservations.get(order.reservation_id)
            assert reservation is not None
            for line in sorted(reservation.lines, key=lambda line: (line.sku, line.node_id)):
                await uow.stock.release(
                    line.sku, line.node_id, line.qty, LedgerReason.RELEASE, str(order_id)
                )
            await uow.reservations.set_status(reservation.id, ReservationStatus.RELEASED)
            await uow.orders.transition(order, status)
            await self._answer(uow, order)
            await uow.commit()

    async def _park(self, order_id: uuid.UUID) -> bool:
        async with self._uow() as uow:
            await uow.orders.park(order_id, self._settings.retry_delay)
            await uow.commit()
        return False

    async def _answer(self, uow: UnitOfWork, order: Order) -> None:
        status_code, body = self._present(await load_view(uow, order))
        await uow.idempotency.answer_for_order(order.id, status_code=status_code, body=body)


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
