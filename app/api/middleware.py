"""Per request: bind a request id, then time, count and log the answer."""

import logging
import time

from starlette.datastructures import Headers, MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app import metrics
from app.tracing import HEADER, bind_request_id, new_request_id, unbind_request_id

log = logging.getLogger("inventory.http")


class RequestContext:
    """Plain ASGI middleware, so the response body streams through untouched."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        request_id = new_request_id(Headers(scope=scope).get(HEADER))
        token = bind_request_id(request_id)
        started = time.perf_counter()
        status = 500  # unless a response starts, the server answers 500

        async def send_with_id(message: Message) -> None:
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
                MutableHeaders(scope=message).append(HEADER, request_id)
            await send(message)

        try:
            await self.app(scope, receive, send_with_id)
        finally:
            elapsed = time.perf_counter() - started
            # The route template ("/orders/{order_id}"), so labels stay few.
            route = getattr(scope.get("route"), "path", "unmatched")
            method = scope["method"]
            metrics.record_request(method, route, status, elapsed)
            log.info("%s %s %d %.1fms", method, scope["path"], status, elapsed * 1000)
            unbind_request_id(token)
