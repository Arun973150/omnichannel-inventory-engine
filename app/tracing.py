"""Request IDs: one id follows a request through logs, the payment provider and the saga.

The id comes from the client's X-Request-ID header, or is made here. It is
stored on the order, so a replica that resumes another replica's saga logs
under the id of the request that started it: one grep finds the whole story.
"""

import contextvars
import logging
import re
import uuid

HEADER = "X-Request-ID"
_VALID = re.compile(r"^[A-Za-z0-9._:-]{1,64}$")
_current: contextvars.ContextVar[str | None] = contextvars.ContextVar("request_id", default=None)


def new_request_id(incoming: str | None) -> str:
    """The client's id if it is safe to log and store, else a fresh one."""
    return incoming if incoming and _VALID.match(incoming) else uuid.uuid4().hex


def current_request_id() -> str | None:
    return _current.get()


def bind_request_id(value: str | None) -> contextvars.Token[str | None]:
    return _current.set(value)


def unbind_request_id(token: contextvars.Token[str | None]) -> None:
    _current.reset(token)


class RequestIdFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        record.request_id = _current.get() or "-"
        return True


def configure_logging(level: str) -> None:
    """Log the app's own loggers to stderr, each line tagged with the request id."""
    handler = logging.StreamHandler()
    handler.addFilter(RequestIdFilter())
    handler.setFormatter(
        logging.Formatter("%(asctime)s %(levelname)s %(name)s [%(request_id)s] %(message)s")
    )
    logger = logging.getLogger("inventory")
    logger.handlers[:] = [handler]
    logger.setLevel(level.upper())
