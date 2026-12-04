import asyncio
import time
from collections.abc import Awaitable
from enum import StrEnum
from typing import Any

import httpx

from app import metrics
from app.domain.enums import ChargeResult, ChargeState
from app.tracing import HEADER, current_request_id

_STATE = {
    "succeeded": ChargeState.CHARGED,
    "declined": ChargeState.DECLINED,
    "voided": ChargeState.NOT_CHARGED,
}


class HttpPaymentGateway:
    """Client for the payment provider. Anything ambiguous maps to UNKNOWN, never a guess.

    Every call has a hard deadline: httpx timeouts are per phase (connect, read...),
    so a slow trickle of bytes could otherwise hold a checkout open far longer.
    """

    def __init__(self, client: httpx.AsyncClient, timeout_s: float) -> None:
        self._client = client
        self._timeout_s = timeout_s

    async def charge(self, key: str, amount_minor: int, token: str | None) -> ChargeResult:
        return await _measured("charge", self._charge(key, amount_minor, token))

    async def lookup(self, key: str) -> ChargeState:
        return await _measured("lookup", self._lookup(key))

    async def void(self, key: str) -> ChargeState:
        return await _measured("void", self._void(key))

    async def _charge(self, key: str, amount_minor: int, token: str | None) -> ChargeResult:
        response = await self._send(
            "POST",
            "/charges",
            json={"key": key, "amount_minor": amount_minor, "token": token},
        )
        if response is None:
            return ChargeResult.UNKNOWN
        if response.status_code == 200 and response.json().get("status") == "succeeded":
            return ChargeResult.APPROVED
        if response.status_code == 402:
            return ChargeResult.DECLINED
        return ChargeResult.UNKNOWN

    async def _lookup(self, key: str) -> ChargeState:
        response = await self._send("GET", f"/charges/{key}")
        if response is None:
            return ChargeState.UNKNOWN
        if response.status_code == 404:
            return ChargeState.NOT_FOUND
        if response.status_code == 200:
            return _STATE.get(response.json().get("status"), ChargeState.UNKNOWN)
        return ChargeState.UNKNOWN

    async def _void(self, key: str) -> ChargeState:
        response = await self._send("POST", f"/charges/{key}/void")
        if response is None or response.status_code not in (200, 409):
            return ChargeState.UNKNOWN
        return _STATE.get(response.json().get("status"), ChargeState.UNKNOWN)

    async def _send(self, method: str, path: str, **kwargs: Any) -> httpx.Response | None:
        """The provider's answer, or None if it gave none in time.

        Sends the request id along, so the provider's logs match ours.
        """
        request_id = current_request_id()
        headers = {HEADER: request_id} if request_id else None
        try:
            async with asyncio.timeout(self._timeout_s):
                return await self._client.request(method, path, headers=headers, **kwargs)
        except (httpx.HTTPError, TimeoutError):
            return None


async def _measured[T: StrEnum](op: str, call: Awaitable[T]) -> T:
    started = time.perf_counter()
    outcome = await call
    metrics.record_payment(op, str(outcome), time.perf_counter() - started)
    return outcome
