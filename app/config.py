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
    payment_url: str = "http://payments:8000"
    payment_timeout_seconds: float = 2.0
    lease_ttl_seconds: float = 15.0
    unknown_grace_seconds: float = 10.0
    saga_retry_seconds: float = 2.0
    checkout_wait_seconds: float = 5.0
    hot_sku_shards: int = 0
    hot_sku_holds_per_second: float = 20.0
    log_level: str = "INFO"

    @classmethod
    def from_env(cls) -> "Settings":
        env = os.environ.get
        return cls(
            database_url=os.environ["DATABASE_URL"],
            instance_id=env("INSTANCE_ID", socket.gethostname()),
            db_pool_size=int(env("DB_POOL_SIZE", "20")),
            hold_ttl_seconds=int(env("HOLD_TTL_SECONDS", "300")),
            allocation_budget_ms=float(env("ALLOCATION_BUDGET_MS", "50")),
            workers_enabled=env("WORKERS_ENABLED", "true").lower() == "true",
            sweep_interval_seconds=float(env("SWEEP_INTERVAL_SECONDS", "1")),
            payment_url=env("PAYMENT_URL", "http://payments:8000"),
            payment_timeout_seconds=float(env("PAYMENT_TIMEOUT_SECONDS", "2")),
            lease_ttl_seconds=float(env("LEASE_TTL_SECONDS", "15")),
            unknown_grace_seconds=float(env("UNKNOWN_GRACE_SECONDS", "10")),
            saga_retry_seconds=float(env("SAGA_RETRY_SECONDS", "2")),
            checkout_wait_seconds=float(env("CHECKOUT_WAIT_SECONDS", "5")),
            hot_sku_shards=int(env("HOT_SKU_SHARDS", "0")),
            hot_sku_holds_per_second=float(env("HOT_SKU_HOLDS_PER_SECOND", "20")),
            log_level=env("LOG_LEVEL", "INFO"),
        )
