import os
import socket
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Settings:
    database_url: str
    instance_id: str
    db_pool_size: int = 20
    hold_ttl_seconds: int = 300
    allocation_budget_ms: float = 50.0
    workers_enabled: bool = True
    sweep_interval_seconds: float = 1.0

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            database_url=os.environ["DATABASE_URL"],
            instance_id=os.environ.get("INSTANCE_ID", socket.gethostname()),
            db_pool_size=int(os.environ.get("DB_POOL_SIZE", "20")),
            hold_ttl_seconds=int(os.environ.get("HOLD_TTL_SECONDS", "300")),
            allocation_budget_ms=float(os.environ.get("ALLOCATION_BUDGET_MS", "50")),
            workers_enabled=os.environ.get("WORKERS_ENABLED", "true").lower() == "true",
            sweep_interval_seconds=float(os.environ.get("SWEEP_INTERVAL_SECONDS", "1")),
        )
