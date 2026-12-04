"""A payment provider that misbehaves on purpose.

Charges are idempotent by key, like real providers. Magic tokens force an
outcome; any other token rolls the dice with the configured rates:

    tok_ok               approved
    tok_decline          declined (402)
    tok_timeout_charged  charged, but the response never arrives in time
    tok_timeout_lost     the request is lost: never charged
    tok_timeout_late     the request is stuck in the network and lands later,
                         unless the key was voided first (then it is refused)

A void on an unknown key leaves a tombstone, so a late charge can never land.
GET /ledger is the provider's truth, used by the invariant checker.

Like a real provider it never forgets a charge: with MOCK_STATE_PATH set,
every record is written to SQLite and reloaded on restart. Requests still in
the network (late charges not yet landed) are lost with the process, as they
would be.
"""

import asyncio
import json
import os
import random
import sqlite3
from dataclasses import dataclass
from typing import Any

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from pydantic import BaseModel

SUCCEEDED, DECLINED, VOIDED = "succeeded", "declined", "voided"
TIMEOUT_KINDS = ("tok_timeout_charged", "tok_timeout_lost", "tok_timeout_late")


@dataclass(frozen=True, slots=True)
class MockConfig:
    decline_rate: float = 0.15
    timeout_rate: float = 0.05
    timeout_delay_s: float = 5.0  # how long a "timed out" request hangs
    late_delay_s: float = 15.0  # when a late charge finally lands
    latency_ms: float = 0.0
    seed: int | None = None
    state_path: str = ":memory:"

    @classmethod
    def from_env(cls) -> "MockConfig":
        env = os.environ.get
        seed = env("MOCK_SEED")
        return cls(
            decline_rate=float(env("MOCK_DECLINE_RATE", "0.15")),
            timeout_rate=float(env("MOCK_TIMEOUT_RATE", "0.05")),
            timeout_delay_s=float(env("MOCK_TIMEOUT_DELAY_S", "5")),
            late_delay_s=float(env("MOCK_LATE_DELAY_S", "15")),
            latency_ms=float(env("MOCK_LATENCY_MS", "0")),
            seed=int(seed) if seed else None,
            state_path=env("MOCK_STATE_PATH", ":memory:"),
        )


class Durable(dict[str, Any]):
    """A dict whose every write also lands in one SQLite table."""

    def __init__(self, db: sqlite3.Connection, table: str) -> None:
        self._db, self._table = db, table
        db.execute(f"CREATE TABLE IF NOT EXISTS {table} (key TEXT PRIMARY KEY, value TEXT)")
        rows = db.execute(f"SELECT key, value FROM {table} ORDER BY rowid").fetchall()
        super().__init__((k, json.loads(v)) for k, v in rows)

    def __setitem__(self, key: str, value: Any) -> None:
        super().__setitem__(key, value)
        with self._db:
            self._db.execute(
                f"INSERT OR REPLACE INTO {self._table} VALUES (?, ?)", (key, json.dumps(value))
            )

    def setdefault(self, key: str, default: Any = None) -> Any:
        if key not in self:
            self[key] = default
        return self[key]

    def clear(self) -> None:
        super().clear()
        with self._db:
            self._db.execute(f"DELETE FROM {self._table}")


class ChargeIn(BaseModel):
    key: str
    amount_minor: int
    token: str | None = None


def create_mock_app(config: MockConfig | None = None) -> FastAPI:
    cfg = config or MockConfig.from_env()
    rng = random.Random(cfg.seed)
    db = sqlite3.connect(cfg.state_path, check_same_thread=False)
    charges = Durable(db, "charges")
    refused = Durable(db, "late_refused")  # key -> True, in arrival order
    in_flight: dict[str, ChargeIn] = {}  # late charges that have not landed yet
    background: set[asyncio.Task[None]] = set()
    app = FastAPI(title="mock payments")

    def answer(key: str) -> JSONResponse:
        record = charges[key]
        code = {SUCCEEDED: 200, DECLINED: 402, VOIDED: 409}[record["status"]]
        return JSONResponse({"key": key, **record}, status_code=code)

    def outcome(token: str | None) -> str:
        if token in ("tok_ok", "tok_decline", *TIMEOUT_KINDS):
            return token
        roll = rng.random()
        if roll < cfg.decline_rate:
            return "tok_decline"
        if roll < cfg.decline_rate + cfg.timeout_rate:
            return rng.choice(TIMEOUT_KINDS)
        return "tok_ok"

    def land(charge: ChargeIn) -> None:
        in_flight.pop(charge.key, None)
        if charge.key in charges:
            refused[charge.key] = True  # fenced by a void, or already settled
        else:
            charges[charge.key] = {"status": SUCCEEDED, "amount_minor": charge.amount_minor}

    async def land_late(charge: ChargeIn) -> None:
        await asyncio.sleep(cfg.late_delay_s)
        if charge.key in in_flight:
            land(charge)

    async def hang() -> JSONResponse:
        await asyncio.sleep(cfg.timeout_delay_s)
        return JSONResponse({"error": "gateway timeout"}, status_code=504)

    @app.post("/charges")
    async def charge(body: ChargeIn) -> JSONResponse:
        if cfg.latency_ms:
            await asyncio.sleep(cfg.latency_ms / 1000)
        if body.key in charges:
            return answer(body.key)
        kind = outcome(body.token)
        if kind == "tok_ok":
            charges[body.key] = {"status": SUCCEEDED, "amount_minor": body.amount_minor}
        elif kind == "tok_decline":
            charges[body.key] = {"status": DECLINED, "amount_minor": body.amount_minor}
        elif kind == "tok_timeout_charged":
            charges[body.key] = {"status": SUCCEEDED, "amount_minor": body.amount_minor}
            return await hang()
        elif kind == "tok_timeout_lost":
            return await hang()
        else:
            in_flight[body.key] = body
            task = asyncio.create_task(land_late(body))
            background.add(task)
            task.add_done_callback(background.discard)
            return await hang()
        return answer(body.key)

    @app.get("/charges/{key}")
    async def lookup(key: str) -> JSONResponse:
        if key not in charges:
            return JSONResponse({"error": "not found"}, status_code=404)
        return JSONResponse({"key": key, **charges[key]})

    @app.post("/charges/{key}/void")
    async def void(key: str) -> JSONResponse:
        record = charges.setdefault(key, {"status": VOIDED, "amount_minor": 0})
        if record["status"] == SUCCEEDED:
            return JSONResponse({"key": key, **record}, status_code=409)
        return JSONResponse({"key": key, **record})

    @app.get("/ledger")
    async def ledger() -> dict[str, Any]:
        return {"charges": charges, "late_refused": list(refused)}

    @app.post("/admin/deliver-late")
    async def deliver_late() -> dict[str, int]:
        """Land every stuck charge now (tests use this instead of waiting)."""
        pending = list(in_flight.values())
        for charge in pending:
            land(charge)
        return {"delivered": len(pending)}

    @app.post("/admin/reset")
    async def reset() -> dict[str, str]:
        charges.clear()
        refused.clear()
        in_flight.clear()
        return {"status": "reset"}

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    return app


app = create_mock_app()
