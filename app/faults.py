"""Deterministic crash injection for testing saga recovery.

FAULT_CRASH_AT names saga steps (comma-separated). When execution reaches one:
- FAULT_MODE=kill  -> the process SIGKILLs itself (real `kill -9`, used in Docker);
- FAULT_MODE=raise -> SimulatedCrash is raised (in-process tests). It derives from
  BaseException so no `except Exception` handler can swallow it, and the open
  transaction is rolled back exactly as if the connection had died.
Disabled unless the variable is set.
"""

import os
import signal

CRASH_POINTS = ("after_checkout_start", "after_charge", "after_paid")


class SimulatedCrash(BaseException):
    pass


class Faults:
    def __init__(self, crash_at: frozenset[str] = frozenset(), mode: str = "kill") -> None:
        unknown = crash_at - set(CRASH_POINTS)
        if unknown:
            raise ValueError(f"unknown crash points: {sorted(unknown)}")
        self._crash_at = crash_at
        self._mode = mode

    @classmethod
    def from_env(cls) -> "Faults":
        names = os.environ.get("FAULT_CRASH_AT", "")
        return cls(
            frozenset(n.strip() for n in names.split(",") if n.strip()),
            os.environ.get("FAULT_MODE", "kill"),
        )

    def crash_point(self, name: str) -> None:
        if name not in self._crash_at:
            return
        if self._mode == "raise":
            raise SimulatedCrash(name)
        os.kill(os.getpid(), signal.SIGKILL)
