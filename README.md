# omnichannel-inventory-engine

Reserves, charges and allocates orders across 5 warehouses and 200 stores with
zero oversell, safe retries and crash recovery. Two stateless FastAPI replicas
behind nginx share one Postgres. Every promise is enforced by the database
(CHECK constraints, conditional updates) and checked by an independent harness.

The design (hard core, consistency model, failure modes, what was left out) is in
[docs/DESIGN.md](docs/DESIGN.md).

## Run it

Needs Docker with Compose v2. `uv` is only needed for the tests and the harness.

```bash
docker compose up --build        # postgres, migrations, 2 replicas, nginx, mock payments
curl localhost:8090/readyz
```

| Service | URL |
|---|---|
| API (load balancer) | http://localhost:8090 (OpenAPI docs at `/docs`) |
| Replica 1 / 2 | http://localhost:8001, http://localhost:8002 |
| Mock payment provider | http://localhost:8099 |
| Postgres | `localhost:55432`, user, password and database `inventory` |

### A checkout by hand

```bash
uv sync && uv run python -m harness.datagen        # 205 nodes, 50 SKUs, ~1,200 units

curl -s localhost:8090/inventory/SKU-001

curl -s -X POST localhost:8090/reservations \
  -H 'Idempotency-Key: r-1' -H 'Content-Type: application/json' \
  -d '{"lines":[{"sku":"SKU-001","qty":1}],"ship_to":{"lat":19.07,"lon":72.87}}'

curl -s localhost:8090/reservations/<reservation_id>/explain   # why these nodes

curl -s -X POST localhost:8090/checkout \
  -H 'Idempotency-Key: c-1' -H 'Content-Type: application/json' \
  -d '{"reservation_id":"<reservation_id>","payment_token":"tok_ok"}'
```

Send a request again with the same key and you get the same bytes back.
`POST /checkout` also takes `lines` + `ship_to` instead of a reservation, to
reserve and buy in one call. Payment tokens: `tok_ok`, `tok_decline`,
`tok_timeout_charged`, `tok_timeout_lost`, `tok_timeout_late`. With no token the
mock provider declines 15 % and times out 5 % of charges.

### API

| Method | Path | |
|---|---|---|
| POST | `/reservations` | Hold a cart for `HOLD_TTL_SECONDS` (default 300). Idempotent |
| GET | `/reservations/{id}` | Status, holds, expiry |
| GET | `/reservations/{id}/explain` | Allocation objective, search stats, greedy baseline, nodes skipped and why |
| POST | `/checkout` | Saga: charge, allocate, confirm. 201 confirmed, 202 payment unknown, 402 declined. Idempotent |
| GET | `/orders/{id}` | Order status, amount, shipments |
| GET | `/inventory/{sku}` | Per node: on hand, safety stock, reserved, sold, sellable, shards |
| PUT | `/inventory/{sku}/{node}/shards` | Split a hot row into shards by hand (the worker also does it). Idempotent |
| GET | `/stats` | Whole system at a glance: units held and sold, reservations and orders by status, overdue holds |
| GET | `/metrics` | Prometheus text format (see [Observability](#observability)) |
| GET | `/healthz`, `/readyz` | Liveness, and readiness (database reachable) |

Errors are `{"error": CODE, "message": ..., "details": {...}}`: 409
`OUT_OF_STOCK` / `STOCK_CONTENTION` / `RESERVATION_NOT_ACTIVE` /
`REQUEST_IN_PROGRESS`, 422 `INVALID_REQUEST` / `UNKNOWN_SKU` / `IDEMPOTENCY_KEY_REUSED`, and 503
`TRANSIENT_CONFLICT` / `DATABASE_UNAVAILABLE` (safe to retry with the same key).

### Observability

- **Request ids.** Every response carries `X-Request-ID` (the client's own, or a
  new one). It is on every log line, sent to the payment provider, and stored on
  the order. A replica that resumes another replica's saga logs under the id of
  the request that started it, so one grep follows an order across replicas:

  ```bash
  docker compose logs app1 app2 | grep <request-id>
  ```

- **`GET /stats`**: units held, sold and sellable, reservations and orders by
  status, holds past expiry. Run it during a chaos test and watch `reserved`
  fall to 0 after a replica is killed.
- **`GET /metrics`** (Prometheus): `http_requests_total` and
  `http_request_duration_seconds` by route template, `payment_calls_total` by
  outcome, `payment_call_duration_seconds`, `worker_items_total` and
  `worker_errors_total` per worker, plus the `/stats` numbers as `inventory_*`
  gauges. Request metrics add up both uvicorn workers of a replica, so scrape
  each replica (`:8001`, `:8002`). The gauges come from Postgres and are the
  same on both, so aggregate them with `max()`. `inventory_stats_up` is 0 if
  the database did not answer.
- **Prometheus** is optional: `docker compose --profile observability up -d`,
  then open http://localhost:9090.

## Tests

```bash
uv sync
docker compose up -d postgres
uv run pytest                    # unit + integration, ~3 min
uv run ruff check . && uv run ruff format --check .
```

The integration tests run two in-process replicas against a real Postgres and
try to break the hard core:
- last-unit races across replicas
- checkout racing expiry
- duplicate requests in flight
- declines, payment timeouts, lost and late charges
- a `kill -9` at every saga step
- sharded rows racing for the last units

After each test, the ledger must explain every counter. CI (GitHub Actions)
runs lint, the full suite and the Docker build on every push.

## Harness (stress + chaos)

Everything outside the app lives in [harness/](harness/): the data generator,
mock payment provider, load generator, chaos monkey, invariant checker and
benchmarks.

```bash
./harness/run_all.sh             # 5,000 checkouts at concurrency 200, chaos for 60 s
```

What the run does:
1. Seeds 50 SKUs and ~1,200 units over 205 nodes.
2. Fires 5,000 checkouts through nginx while `harness/chaos.py` `kill -9`s
   replicas and freezes the payment provider.
3. Replays 500 idempotency keys.
4. Waits for holds to expire and sagas to settle, then checks every invariant:

| Invariant | What it checks |
|---|---|
| conservation | sold + reserved + available + safety = initial, on every (sku, node) |
| no_oversell | reserved + sold ≤ on hand − safety stock, and every shard within its allotment |
| ledger_matches | the append-only ledger explains every counter, per row and per shard |
| shipped_from_stock | every (sku, node) shipped exactly what it sold |
| sagas_finished | no order left in a non-final state |
| no_leaked_holds | reserved = 0 once holds expire, well inside the 6 min target after a replica kill |
| sold_equals_shipped | units sold = units shipped = units in consumed holds |
| money_matches | captured charges = confirmed orders, to the minor unit |
| single_confirm, replay_safe | no order confirmed twice, and every key maps to one order |

Single steps: `python -m harness.datagen`, `harness.load`, `harness.chaos`,
`harness.invariants --settle 180`, `harness.bench_allocation`, `harness.bench_hot_sku`.

## Results

Measured on one laptop (Docker Desktop on Windows) running 2 replicas, nginx
and Postgres. Absolute numbers are modest because the replicas are
Python-CPU-bound there; the invariants are the point.

**`run_all.sh`: 5,000 checkouts under chaos** (3 replica `kill -9`s, 5 payment freezes)

| | Result |
|---|---|
| Checkouts | 477 confirmed, 76 declined, 38 failed after an unknown payment, the rest 409 (5,000 orders chase 1,142 sellable units) |
| Contention | 5 × `409 STOCK_CONTENTION` after 3 re-plans; 168 client retries after a killed replica, all with the same key |
| Replays | 500 checked, 0 differed |
| Invariants | all 10 pass: no oversell, ledger = counters, `reserved = 0`, sold = shipped = 1,040 units, captured = confirmed = 477, 8 late charges refused by the void fence |
| Throughput | 48 req/s, checkout p50 2.3 s, p95 15 s (queueing at 200 in flight on 2 CPU-bound replicas) |

**Allocation** (`bench_allocation`, 1,000 orders, 405 nodes)

| | Split orders | Shipments per order | Proved optimal | Latency |
|---|---|---|---|---|
| Greedy, nearest node per line | 98.7 % | 3.71 | – | – |
| Branch and bound (ours) | **57.6 %** | **1.59** | 99.5 % | p50 1.5 ms, p95 18 ms |

Ours ships from farther nodes on average (833 vs 410 km): one parcel from a
distant warehouse beats four from nearby stores under the objective in
[DESIGN §6](docs/DESIGN.md#6-allocation).

**Hot-SKU sharding** (`bench_hot_sku --shards 8`, one SKU at one node)

| Level | One row | 8 shards | Gain |
|---|---|---|---|
| Reserve transaction against Postgres | 62 holds/s | 123 holds/s | **1.98×** |
| End to end through nginx and 2 replicas | 50 holds/s | 66 holds/s | **1.33×** |

0 deadlocks, 0 failed requests and all stock invariants held in every run.
Design in [DESIGN §7](docs/DESIGN.md#7-hot-sku-sharding-level-3).

## Known limits

- **One Postgres is the system of record.** If it is down, nothing sells. There
  is no database failover. Replicas are stateless and can be added freely.
- **A hot row is bounded by one row lock until it is sharded.** Automatic
  sharding reacts after one worker tick (1 s) of heavy traffic. When few units
  remain, it folds the shards back into the row, so the very last units of a hot
  SKU are again served one at a time, on purpose, to keep strict first come,
  first served.
- **Sharded holds are not strictly first come, first served.** A buyer can get
  `OUT_OF_STOCK` while a few units sit on a shard another transaction has
  locked. The row's reclaim path makes this rare, and units are never lost.
- **Allocation is optimal only within its budget** of 50 ms or 100k expansions.
  Past that, it returns the best plan found, flagged `optimal: false`.
- **Plans can go stale under heavy contention.** The planner reads a lock-free
  snapshot, so a plan can lose its stock before the holds land. It is re-planned
  up to 3 times, then the API returns `409 STOCK_CONTENTION`.
- **Payment unknown keeps stock held** until the provider answers. A long
  provider outage ties up those units. This is by design: we never guess.
- **Idempotency keys are kept forever.** A real system would expire them after
  about a day.
- **On a laptop, throughput is bound by Python CPU in the replicas,** not the
  database. A reservation makes about 12 round trips, each under a millisecond.
- No auth, multi-currency, returns or restocking API.
- **Tracing is request ids in logs,** not spans: no OpenTelemetry export yet.
- **`/stats` and the `inventory_*` gauges count with plain aggregates.** That is
  cheap at this size; a big shop would keep running counters instead.

## With another week

1. **OpenTelemetry spans** on top of the request ids: one trace per checkout
   across replicas, the provider and Postgres. More metrics: lock waits, saga
   age by state, shard balance.
2. **Fewer round trips while the row is locked.** Fold the reservation and line
   inserts into the hold statement, so the lock is held for one round trip
   instead of six. That raises the ceiling of an unsharded row directly.
3. **Expire idempotency keys and archive the ledger**, using partitions by day.
4. **An outbox for downstream events** (order confirmed, shipment created), so
   warehouses can subscribe instead of polling.
5. **Postgres high availability** (streaming replica and failover), with a chaos
   case for it.
6. **Smarter allocation costs**: real carrier rates for split shipments, and
   store opening hours.
7. **Property-based tests** (Hypothesis) that generate random interleavings of
   reserve, checkout, expire and crash, and check them against a model.

## Development

```bash
uv sync
docker compose up -d postgres
uv run alembic upgrade head      # migrations (the stack runs them on start)
uv run pytest
```

Layout:
- `app/api`: routes, schemas, idempotency
- `app/services`: reserve, checkout saga, expiry, recovery, sharding
- `app/domain`: pure models, order state machine, ports
- `app/infra`: SQLAlchemy repositories, unit of work, payment client
- `app/allocation`: the allocators
- `app/main.py`: wires it all together

Dependencies point inward: `api` → `services` → `domain` ← `infra`.
