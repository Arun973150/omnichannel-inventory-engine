import os
import socket
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Settings:
    database_url: str
    instance_id: str
    db_pool_size: int

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            database_url=os.environ["DATABASE_URL"],
            instance_id=os.environ.get("INSTANCE_ID", socket.gethostname()),
            db_pool_size=int(os.environ.get("DB_POOL_SIZE", "20")),
        )
