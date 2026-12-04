# Design: omnichannel inventory reservation & allocation

## 1. The hard core (named before any code was written)

1. **Zero oversell across replicas without a global lock.** Two replicas take the last unit at the same instant.
2. **"Payment unknown" is neither success nor failure.** A timeout may or may not have charged the card.
3. **Allocation is set cover.** Nearest-node-per-line greedy splits orders. We need fewer shipments, within a bounded time.
4. **Saga crash recovery.** A replica is `kill -9`'d mid-checkout. What is persisted, and who finishes the order?

**Assumptions.** One Postgres is the system of record; replicas are stateless. Stock is per `(sku, node)`; safety stock is never sold online. Holds last 5 minutes on **database time**, never a replica clock. The provider is idempotent by key and supports `lookup` and `void` (like Stripe). Distance is great-circle km.

## 2. Architecture

```
 clients ── Idempotency-Key on every write; retry 5xx with the same key
    │
 nginx :8090 ── load balancer; re-sends a request only if it could not connect
    ├──────────────────────────┐
    ▼                          ▼
  app1                       app2      identical and stateless; FastAPI, 2 processes each
  ┌─ inside each replica ─────────────────────────────┐
  │ api        routes · Idempotency-Key · error → HTTP │
  │ services   reserve · checkout saga · hold expiry   │── HTTP ──► payments (mock provider)
  │ allocation branch-and-bound (greedy = baseline)    │           15 % decline, 5 % timeout
  │ workers    hold-expiry · saga-recovery · hot-SKU   │           (charged / lost / late)
  │            sharding: every 1 s, on both replicas   │
  │ infra      SQLAlchemy repositories · unit of work  │
  └────────────────────────┬───────────────────────────┘
                           ▼  short transactions; workers claim rows FOR UPDATE SKIP LOCKED
 Postgres 16 ── stock (+ shards) · ledger · reservations · orders (the saga) · shipments ·
                idempotency_keys; CHECK constraints are the last line of defence

 harness/ (outside the app): datagen · load · chaos · invariants · benchmarks · mock_payment
```

Layers: `api` → `services` → `domain` (pure models, order state machine) ← `infra`; `app/main.py` wires them. Replicas share only Postgres, so any replica can finish any request or saga.

## 3. Data model

| Table | Purpose |
|---|---|
| `stock(sku, node, on_hand, safety_stock, reserved, sold, allotted)` | `CHECK reserved + sold + allotted <= GREATEST(on_hand - safety_stock, 0)`. `allotted` = units handed to shards |
| `stock_shards(sku, node, shard, allotted, reserved, sold)` | Slices of a hot row, each `CHECK reserved + sold <= allotted` |
| `stock_ledger` | Append-only ±reserved / ±sold per move (HOLD, RELEASE, EXPIRE, COMMIT); sums to the counters |
| `reservations`, `reservation_lines` | The pinned `(sku, node, qty, shard)` plan. HELD → CHECKING_OUT → CONSUMED, or RELEASED / EXPIRED |
| `orders`, `order_events` | **The persisted saga**: status, lease owner and expiry, attempts; each transition logged |
| `shipments`, `shipment_lines` | The allocation that was confirmed |
| `idempotency_keys(endpoint, key)` | Request hash, status code and the exact response bytes |

## 4. Consistency model (chosen on purpose)

- **Read Committed plus conditional updates, no global lock.** A hold is `UPDATE stock SET reserved = reserved + q WHERE sku, node AND sellable >= q`. A concurrent buyer waits for that one row, then Postgres re-checks the `WHERE` on the new values, so the loser of the last unit matches 0 rows and gets `409 OUT_OF_STOCK`. Rows are locked in `(sku, node)` order, so holds cannot deadlock. The CHECK constraint rejects any oversell even from a buggy code path.
- **Plan optimistically, apply pessimistically.** The allocator plans from a lock-free snapshot. Holds are applied in a savepoint. If any hold matches 0 rows, the savepoint is rolled back (dropping row locks Postgres would otherwise keep) and we re-plan, up to 3 times, then answer `409 STOCK_CONTENTION`.
- **Idempotency.** Single-transaction writes claim the key, act and store the exact response in one transaction. Checkout stores its answer when the saga first reaches an answerable state, maybe on another replica; a replay arriving meanwhile waits for it. Same key, different body: `422`.
- **503 + `Retry-After` is always safe to retry**: a deadlock abort (`TRANSIENT_CONFLICT`) or a database restart (`DATABASE_UNAVAILABLE`). The cut-off work committed together with its key, or not at all.

## 5. Checkout saga and recovery

```
PAYMENT_PENDING ──approved──► PAID ──allocate──► CONFIRMED                     201
   │  └─declined──► PAYMENT_DECLINED, holds released                           402
   └─timeout, or owner died──► PAYMENT_UNKNOWN (holds kept)                    202
          lookup: CHARGED ─► PAID      DECLINED ─► PAYMENT_DECLINED
                  NOT_FOUND after grace ─► void (fence) ─► PAYMENT_FAILED, holds released
                  provider down ─► stay UNKNOWN, retry later (never guess)
```

- **Reserve first, charge second**, so allocation can never fail after money is taken.
- **What is persisted:** the order row *is* the saga: its status after every step, plus a lease. A step locks the row and acts only from the status it expects, so a repeated step is a no-op. The provider key is the order id, so a repeated charge returns the first result.
- **Who resumes it:** the creating request holds a 15 s lease. The recovery worker on **every** replica claims orders with an expired lease (`SKIP LOCKED`) and continues from the stored status. An owner that died in PAYMENT_PENDING may or may not have charged, so recovery moves the order to PAYMENT_UNKNOWN and reconciles.
- **Unknown payment:** stock stays held (the expiry sweeper skips `CHECKING_OUT`) until lookup decides. A void leaves a tombstone, so a charge still in the network can never land later. Each failure undoes exactly what was done: holds go back through the ledger; nothing is allocated before PAID.

## 6. Allocation

Objective, in order: fewest nodes, then least total distance, then node ids as a deterministic tie-break. **Branch-and-bound set cover** starts from greedy's plan as the incumbent, so it never does worse than greedy; it branches on the most constrained SKU and prunes with a lower bound on extra nodes and distance. **Cost is bounded:** 100k expansions or 50 ms, then the best plan so far is returned with `optimal: false`. `GET /reservations/{id}/explain` shows the objective, search stats, greedy's plan and the nearer nodes skipped, with reasons. On the harness set (1,000 orders, 405 nodes) greedy splits **98.7 %** of orders (3.71 shipments), ours **57.6 %** (1.59); 99.5 % are proved optimal, p95 18 ms.

## 7. Hot-SKU sharding (Level 3)

One row is one lock, so all buyers of a hot product at one node queue behind it. A hot row is split into N `stock_shards` (the two CHECKs still prove no oversell for the row). A hold takes a random shard nobody has locked (`SKIP LOCKED`), else waits on one; lock order stays `(sku, node)`, shards ascending, then the row. A worker shards rows above `HOT_SKU_HOLDS_PER_SECOND` and folds shards back when few units remain, so the last units stay first come, first served. Measured with 8 shards on one SKU: **1.98×** holds/s at the database, **1.33×** end to end on two laptop replicas (bound by Python CPU), 0 deadlocks.

## 8. Failure modes

| Failure | What happens |
|---|---|
| Two replicas race for the last unit | The conditional update lets exactly one win; the other gets 409 (tested: 40 racers, 1 unit) |
| Abandoned cart | Expiry workers release it within ~1 s of `expires_at`, with no API call |
| Checkout and expiry at the same moment | Both lock the reservation row; the first wins, the other sees the new status |
| Payment declined, unknown or late | See §5: release; hold and reconcile; never guess; tombstone |
| `kill -9` at any saga step | Another replica resumes once the lease expires (tested at every crash point) |
| Retry or double click | Same key → same bytes; concurrent duplicates wait for the one answer |
| Replica or Postgres restarts | nginx re-sends on connect errors; the API answers 503; clients retry with the same key |
| Bug in application code | CHECK constraints reject the write; the harness checks the ledger against the counters |

## 9. Deliberately left out

Auth, multi-currency, splitting one line across parcels, returns and restocking APIs (the harness seeds stock); database failover, metrics and tracing (one Postgres is a single point of failure). **No message broker:** Postgres leases and `SKIP LOCKED` already resume idempotent steps at least once, with one less moving part.
