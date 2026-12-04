"""The client must turn every ambiguous answer into UNKNOWN, never a guess."""

import asyncio

import httpx
import pytest

from app.domain.enums import ChargeResult, ChargeState
from app.infra.payment_http import HttpPaymentGateway
from app.tracing import bind_request_id, unbind_request_id


def gateway(handler) -> HttpPaymentGateway:
    client = httpx.AsyncClient(transport=httpx.MockTransport(handler), base_url="http://p")
    return HttpPaymentGateway(client, timeout_s=0.1)


def reply(code: int, **payload):
    return lambda request: httpx.Response(code, json=payload)


def refuse(request: httpx.Request) -> httpx.Response:
    raise httpx.ConnectError("refused", request=request)


async def stall(request: httpx.Request) -> httpx.Response:
    await asyncio.sleep(5)
    return httpx.Response(200, json={"status": "succeeded"})


@pytest.mark.parametrize(
    ("handler", "expected"),
    [
        (reply(200, status="succeeded"), ChargeResult.APPROVED),
        (reply(402, status="declined"), ChargeResult.DECLINED),
        (reply(200, status="processing"), ChargeResult.UNKNOWN),
        (reply(409, status="voided"), ChargeResult.UNKNOWN),
        (reply(500), ChargeResult.UNKNOWN),
        (reply(504), ChargeResult.UNKNOWN),
        (refuse, ChargeResult.UNKNOWN),
        (stall, ChargeResult.UNKNOWN),
    ],
)
async def test_charge(handler, expected):
    assert await gateway(handler).charge("k", 100, "tok") == expected


@pytest.mark.parametrize(
    ("handler", "expected"),
    [
        (reply(200, status="succeeded"), ChargeState.CHARGED),
        (reply(200, status="declined"), ChargeState.DECLINED),
        (reply(200, status="voided"), ChargeState.NOT_CHARGED),
        (reply(200, status="processing"), ChargeState.UNKNOWN),
        (reply(404), ChargeState.NOT_FOUND),
        (reply(503), ChargeState.UNKNOWN),
        (refuse, ChargeState.UNKNOWN),
    ],
)
async def test_lookup(handler, expected):
    assert await gateway(handler).lookup("k") == expected


@pytest.mark.parametrize(
    ("handler", "expected"),
    [
        (reply(200, status="voided"), ChargeState.NOT_CHARGED),
        (reply(409, status="succeeded"), ChargeState.CHARGED),  # too late to void
        (reply(200, status="declined"), ChargeState.DECLINED),
        (reply(409, status="processing"), ChargeState.UNKNOWN),
        (reply(500), ChargeState.UNKNOWN),
        (stall, ChargeState.UNKNOWN),
    ],
)
async def test_void(handler, expected):
    assert await gateway(handler).void("k") == expected


async def test_the_request_id_is_sent_to_the_provider() -> None:
    seen: list[str | None] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.headers.get("X-Request-ID"))
        return httpx.Response(200, json={"status": "succeeded"})

    token = bind_request_id("trace-7")
    try:
        await gateway(handler).charge("k1", 100, "tok")
    finally:
        unbind_request_id(token)
    await gateway(handler).lookup("k1")

    assert seen == ["trace-7", None]
