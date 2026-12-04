"""Background loops that keep the system moving without any API call."""

import asyncio
import contextlib
import logging
import random
from collections.abc import Awaitable, Callable

from app import metrics

log = logging.getLogger("inventory.workers")

Job = Callable[[], Awaitable[int]]


class WorkerPool:
    """Runs each job in its own loop until stopped.

    A job returns how many items it handled; while it keeps finding work it is
    called again immediately, otherwise the loop sleeps for about `interval`.
    Jitter keeps replicas from polling in lockstep.
    """

    def __init__(self) -> None:
        self._tasks: list[asyncio.Task[None]] = []

    def start(self, name: str, job: Job, interval_s: float) -> None:
        self._tasks.append(asyncio.create_task(self._loop(name, job, interval_s), name=name))

    async def stop(self) -> None:
        for task in self._tasks:
            task.cancel()
        for task in self._tasks:
            with contextlib.suppress(asyncio.CancelledError):
                await task
        self._tasks.clear()

    @staticmethod
    async def _loop(name: str, job: Job, interval_s: float) -> None:
        while True:
            handled = 0
            try:
                handled = await job()
                metrics.record_worker(name, handled)
                if handled:
                    log.info("%s handled %d", name, handled)
            except Exception:
                metrics.record_worker(name, 0, failed=True)
                log.exception("%s failed; retrying", name)
            if not handled:
                await asyncio.sleep(interval_s * random.uniform(0.8, 1.2))
