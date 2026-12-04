from app.domain.enums import LedgerReason, ReservationStatus
from app.infra.db.uow import UnitOfWork


class HoldExpiryService:
    """Returns expired holds to sellable stock. Runs on every replica."""

    def __init__(self, batch_size: int = 200) -> None:
        self._batch_size = batch_size

    async def expire_due(self, uow: UnitOfWork) -> int:
        async with uow:
            due = await uow.reservations.lock_expired(self._batch_size)
            # Release in the global lock order (sku, node, then shards before the
            # row), the order holds are taken in, so a sweep can never deadlock.
            lines = sorted(
                ((line, reservation.id) for reservation in due for line in reservation.lines),
                key=lambda item: (
                    item[0].sku,
                    item[0].node_id,
                    item[0].shard is None,
                    item[0].shard or 0,
                    str(item[1]),
                ),
            )
            for line, reservation_id in lines:
                await uow.stock.release(
                    line.sku,
                    line.node_id,
                    line.shard,
                    line.qty,
                    LedgerReason.EXPIRE,
                    str(reservation_id),
                )
            for reservation in due:
                await uow.reservations.set_status(reservation.id, ReservationStatus.EXPIRED)
            await uow.commit()
        return len(due)
