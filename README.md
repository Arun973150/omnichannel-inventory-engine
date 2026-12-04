# omnichannel-inventory-engine

Reserves, charges and allocates orders across warehouses and stores with zero oversell,
safe retries and crash recovery.

## Quick start

```bash
docker compose up --build
curl http://localhost:8080/readyz
```

| Service  | URL                     |
|----------|-------------------------|
| API (LB) | http://localhost:8080   |
| Replica 1| http://localhost:8001   |
| Replica 2| http://localhost:8002   |
| Postgres | localhost:55432         |

## Development

```bash
uv sync
docker compose up -d postgres
uv run pytest
uv run ruff check .
```
