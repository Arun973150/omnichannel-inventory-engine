# Design: omnichannel inventory reservation & allocation

## 1. The hard core (named before any code was written)

1. **Zero oversell across replicas without a global lock.** Two replicas take the last unit at the same instant.
2. **"Payment unknown" is neither success nor failure.** A timeout may or may not have charged the card.
3. **Allocation is set cover.** Nearest-node-per-line greedy splits orders. We need fewer shipments, within a bounded time.
4. **Saga crash recovery.** A replica is `kill -9`'d mid-checkout. What is persisted, and who finishes the order?

Everything else (CRUD, expiry timers, HTTP plumbing) is ordinary work.

## 2. Assumptions

- One Postgres is the system of record. Its availability is the system's availability. Replicas are stateless.
- Stock is counted per `(sku, node)`. Safety stock is held back from online orders at that node.
- A hold lasts 5 minutes by default (`HOLD_TTL_SECONDS`). Expiry uses **database time** only, never a replica's clock.
- The payment provider is idempotent by key and supports `lookup` and `void` by key, as Stripe-style providers do. The mock in `harness/mock_payment` behaves this way.
- Delivery is to one address. "Distance" means great-circle km from node to address.

## 3. Components

```
             clients (Idempotency-Key on every write)
                              │
                         nginx (LB, retries on connect error)
                  ┌───────────┴───────────┐
               app1 (FastAPI)          app2 (FastAPI)       identical, stateless
               ├ API routes            ├ API routes
               ├ services: reserve / checkout saga / expiry / recovery
               ├ allocator: branch-and-bound (greedy baseline)
               └ workers: hold-expiry, saga-recovery (both replicas, SKIP LOCKED)
                  └───────────┬───────────┘
                         Postgres 16  ◄── CHECK constraints are the last line of defence
                              │
            payments (mock): declines, timeouts, lost & late charges
```

Code layers: `api` → `services` → `domain` (pure: models, allocator ports, order state machine) ← `infra` (SQLAlchemy repositories, unit of work, HTTP payment client). `app/main.py` is the only place that wires concrete classes together.

## 4. Data model

| Table | Purpose |
|---|---|
| `stock(sku, node_id, on_hand, safety_stock, reserved, sold, allotted)` | Counters, guarded by `CHECK reserved + sold + allotted <= GREATEST(on_hand - safety_stock, 0)` (`no_oversell`). `allotted` = units handed to shards |
| `stock_shards(sku, node_id, shard, allotted, reserved, sold)` | Hot-row shards (§7a), each guarded by `CHECK reserved + sold <= allotted` |
| `stock_ledger` | Append-only `d_reserved` / `d_sold` per move (HOLD, RELEASE, EXPIRE, COMMIT), with the shard it hit; must sum to the counters, row by row and shard by shard |
| `reservations`, `reservation_lines` | The pinned `(sku, node, qty)` plan, plus which shard holds the units. Status: HELD → CHECKING_OUT → CONSUMED, or RELEASED / EXPIRED |
| `orders` | **The persisted saga**: `status`, `lease_owner`, `lease_until`, `attempts` |
| `order_events` | Every status transition, for audit |
| `shipments`, `shipment_lines` | Allocation result |
| `idempotency_keys(endpoint, key)` | Request hash, status, exact response bytes (TEXT, not JSONB, so replays are byte-identical), `order_id` |

## 5. Consistency model (chosen on purpose)

- **Stock: Read Committed plus conditional atomic updates.** Holds use `UPDATE stock SET reserved = reserved + q WHERE … AND sellable >= q`. A concurrent update waits for the row lock and then **re-evaluates the WHERE** against the new row, so the second buyer of the last unit simply matches 0 rows. There is no global lock and no SERIALIZABLE retry storm. Locks are always taken in `(sku, node)` order, so deadlocks cannot happen. The CHECK constraint backs this up: even a buggy code path is rejected by Postgres.
- **Optimistic plan, pessimistic apply.** The allocator plans from a lock-free snapshot. The holds are applied in a savepoint. If any hold matches 0 rows, we re-plan (up to 3 times), then return `409 STOCK_CONTENTION`. The savepoint is used even for a single hold: an UPDATE that waited for a row lock and then no longer matched **keeps that lock** in Postgres, and rolling back the savepoint is what drops it before re-planning onto other rows. (Skipping it was tried as an optimisation; the load test found deadlocks within a minute.)
- **Transient conflicts are retryable.** If Postgres does abort a transaction (deadlock `40P01`, serialization `40001`), the API answers `503 TRANSIENT_CONFLICT` with `Retry-After`. Nothing was written, so a retry with the same key is safe.
- **Plan at reserve, commit after payment.** Checkout charges for units that are already held, so allocation can never fail after money has been taken. `PAID → CONFIRMED` is the only edge out of PAID.
- **Idempotency.** Single-step writes claim the key, run the action and store the response in **one transaction**. Checkout has several steps: the saga writes the answer when it first reaches an answerable state, which may happen on another replica after a crash. A replay that arrives while the first call is still running waits for that answer. Business errors are stored and replayed too. The same key with a different body returns 422.

## 6. Checkout saga

```
PAYMENT_PENDING ──approved──► PAID ──allocate──► CONFIRMED          (201)
     │ └─declined──► PAYMENT_DECLINED  holds released                  (402)
     └─timeout / owner died──► PAYMENT_UNKNOWN                         (202)
            lookup: CHARGED ──► PAID
                    DECLINED ─► PAYMENT_DECLINED
                    NOT_FOUND, older than grace ─► void (fence) ─► PAYMENT_FAILED, holds released
                    unreachable ─► park, retry later (never guess)
```

- **Safety: guarded transitions.** Each step locks the order row and acts only if the status is what it expects. Running a step twice is a no-op. Payment calls are keyed by order id, so a repeated charge returns the provider's existing record instead of charging again.
- **Liveness: leases.** The request that created the order holds a 15 s lease. The recovery worker on *every* replica picks unfinished orders with an expired lease (`FOR UPDATE SKIP LOCKED`) and resumes them. If the owner died while PAYMENT_PENDING, recovery cannot know whether the charge left, so it moves the order to PAYMENT_UNKNOWN and reconciles.
- **Late charges are fenced.** A void on an unknown key leaves a tombstone at the provider, so a charge stuck in the network can never land afterwards. If the void finds the charge already succeeded, we ship the order instead.
- While payment is unknown, the reservation is `CHECKING_OUT`. The expiry sweeper ignores it, so a slow payment never loses its stock. Only a terminal outcome releases the holds.

## 7. Allocation

The objective is lexicographic: (fewest nodes, then least total distance, then sorted node ids as a deterministic tie-break).

- **Branch-and-bound set cover.** Greedy's plan is the starting incumbent, so we are never worse than greedy. Search branches on the most-constrained SKU first, and prunes with a lower bound on extra nodes and distance. Visited node sets are memoised.
- **Bounded.** The search stops at 100k expansions or a 50 ms budget, and returns the best plan found with `optimal: false`.
- `GET /reservations/{id}/explain` (Level 3) shows the objective, search stats, the greedy baseline, and nearer nodes that were skipped and why.
- Benchmark (`harness/bench_allocation.py`, 1,000 orders, 405 nodes): greedy splits **98.7 %** of orders into 3.71 shipments on average, ours splits **57.6 %** into 1.59. Ours is proved optimal on 99.5 % of orders, with p50 1.5 ms and p95 18 ms.

## 7a. Hot-SKU sharding (Level 3)

One `(sku, node)` row is one lock, so all buyers of a hot product at one warehouse queue behind each other, and each holds the lock for its whole transaction. Sharding splits that row:

- `stock_shards` holds N slices. The row's `allotted` counts what it handed out, so the two CHECKs together still prove no oversell for the `(sku, node)` as a whole. Shards are invisible in the API: `GET /inventory/{sku}` reports totals.
- **Hold path:** take a random shard with room that nobody has locked (`FOR UPDATE SKIP LOCKED`). If all are busy, queue on a random shard (even queues). The row is the last resort: it keeps ~10 % for holds bigger than any shard, and pulls units back from idle shards when the stock is fragmented. Release and sale go to the shard recorded on the reservation line.
- **Lock order** (no deadlocks): `(sku, node)` ascending, and within one, shards ascending, then the row. Waits on shards only move up in shard order. The rebalancer locks the row first, but only with SKIP LOCKED, so it never waits and cannot close a cycle. A failed idle-shard try is rolled back before any wait. `SKIP LOCKED … LIMIT 1` keeps the lock on shards it locked and then passed over, and the benchmark caught that stray lock closing a cycle.
- **Worker** on every replica: reads new ledger rows by primary key range. A row taking more than `HOT_SKU_HOLDS_PER_SECOND` holds is split into `HOT_SKU_SHARDS` shards. Shards that drift from their target are topped up. When fewer than 4 units per shard remain, everything returns to the row, so the last units behave exactly as an unsharded row (strict first come, first served). Operators can also `PUT /inventory/{sku}/{node}/shards`.
- **Measured** (`harness/bench_hot_sku.py`): see §7b.

## 7b. Hot-SKU benchmark

One SKU at one node, every buyer wanting 1 unit, same machine (a laptop running Docker Desktop), 8 shards vs one row:

| Level | One row | 8 shards | Gain |
|---|---|---|---|
| Transaction (4 client processes × 32 connections run the reserve transaction against Postgres, 15 s) | 62 holds/s, p50 1.5 s | 123 holds/s, p50 0.6 s | **1.98×** |
| End to end (2,000 HTTP reserves, 200 in flight, nginx → 2 replicas) | 50 holds/s, p50 3.5 s | 66 holds/s, p50 2.3 s | **1.33×** |

Every run checks `reserved == ledger == reservation lines`, shards sum to `allotted`, nothing sold, and `pg_stat_database.deadlocks` unchanged: all held, with 0 deadlocks and 0 failed requests.

The transaction level shows what sharding buys at the database: the lock is no longer one queue. End to end gains less because two replicas on a laptop are bound by Python CPU (about 12 round trips per reserve), so the row lock is only part of each request's time. With more replicas the end-to-end number would move toward the transaction-level one.

## 8. Failure modes

| Failure | What happens |
|---|---|
| Two replicas race for the last unit | The conditional UPDATE lets exactly one win. The loser gets 409 OUT_OF_STOCK (tested: 40 racers, 1 unit) |
| Abandoned cart | The expiry worker on both replicas releases it within one sweep after `expires_at` (SKIP LOCKED, global lock order) |
| Checkout vs expiry at the same moment | `start_checkout` and the sweeper both need the reservation row. Whoever gets it first wins, and the other sees the new status (tested) |
| Card declined | Holds released, PAYMENT_DECLINED, 402 |
| Payment timeout | 202 PAYMENT_UNKNOWN, holds kept, reconciled by lookup/void |
| Provider down | Order stays UNKNOWN with holds kept until the provider answers. We never guess |
| Late charge after void | Refused by the tombstone. Money and orders still match |
| `kill -9` at any saga step | Another replica resumes after the lease expires (tested at each crash point, plus a 60-order crash storm) |
| Client retries / double-click | The same key returns the same bytes. Concurrent duplicates wait for the one answer (tested with 20 at once) |
| Replica dies mid-request behind nginx | nginx retries on connect error. Clients retry 5xx with the same key, which is safe because of idempotency |
| Bug in application code | The CHECK constraint rejects the write; the ledger vs counters check catches drift |

## 9. Deliberately left out

- **Auth, multi-currency, partial shipments of a line, returns, and restocking APIs.** Stock is seeded by the harness.
- **A message broker.** Postgres plus leases and SKIP LOCKED gives at-least-once resumption with idempotent steps, with one less moving part.
- **Metrics and tracing.** Logs only.
