# Design: omnichannel inventory reservation & allocation

## 1. What makes this hard

Holding stock and charging a card is easy for one user. It gets hard with two replicas, thousands of shoppers and processes that die mid-request. Before coding I named the four problems the design must answer:

1. **Zero oversell, without a global lock.** Two replicas may take the last unit at the same instant; exactly one may win.
2. **"Payment unknown" is its own outcome.** A provider timeout may or may not have charged the card. Guessing either way loses money.
3. **Allocation is set cover.** Nearest node per line splits most orders. We want fewer shipments, found in bounded time.
4. **A replica can die mid-checkout.** Something must remember how far the order got, and someone else must finish it.

**Assumptions.** One Postgres is the system of record; replicas keep no state. Stock is per `(sku, node)` and safety stock is never sold online. Holds last 5 minutes on the database clock, so drifting replica clocks still agree. The provider is idempotent by key and supports `lookup` and `void`, as Stripe does. Distance is great-circle km.

## 2. Architecture

![Architecture: clients, nginx, two stateless replicas, Postgres, mock payment provider and the harness](architecture.svg)

nginx spreads requests over two identical replicas, each running the API, services, allocator and three background workers. Since everything that matters lives in Postgres, any replica can answer any request or finish any order, and killing one loses nothing.

## 3. Data model

| Table | What it holds |
|---|---|
| `stock` | Per `(sku, node)`: on_hand, safety_stock, reserved, sold, allotted. `CHECK reserved + sold + allotted ≤ on_hand − safety_stock` |
| `stock_shards` | Slices of a busy row, each `CHECK reserved + sold ≤ allotted` |
| `stock_ledger` | Every movement (hold, release, expire, sale), append-only; it must sum to the counters |
| `reservations`, `_lines` | The cart and the exact `(sku, node, qty)` plan held for it |
| `orders`, `order_events` | The checkout saga: status, lease, and a log of every transition |
| `shipments`, `_lines` | What was shipped from where |
| `idempotency_keys` | Request key, a hash of its body, and the exact response sent |

## 4. How stock stays consistent

I chose Read Committed with conditional updates instead of a global lock. A hold is one statement: `UPDATE stock SET reserved = reserved + q WHERE sku, node AND sellable >= q`. When two buyers race for the last unit, the second waits on the row lock, then Postgres re-checks the `WHERE` against the new values; the loser updates 0 rows and gets `409 OUT_OF_STOCK`. Only buyers of the same row ever wait, and rows are locked in `(sku, node)` order, so carts cannot deadlock. The CHECK constraints back this up: even buggy code could not store an oversold row.

The allocator plans from a lock-free snapshot; the holds are then applied in a savepoint. If someone took the stock meanwhile, the savepoint is rolled back (releasing its locks) and the order is re-planned, at most three times before `409 STOCK_CONTENTION`.

Every write carries an `Idempotency-Key`. A reservation claims the key, does its work and stores its exact response in one transaction, so a retry gets the same bytes and never holds twice; the same key with a different body gets `422`. A deadlock abort or database restart returns `503` with `Retry-After`; nothing was half-done, so a retry is safe.

## 5. Checkout and crash recovery

![Checkout saga states and how an unknown payment is reconciled](saga.svg)

Checkout reserves first and charges second, so once money is taken, allocation cannot fail. The order row *is* the saga: its status is committed after every step, and a step acts only from the status it expects, so repeating a step does nothing. The provider key is the order id, so a repeated charge returns the first result.

The replica that starts an order holds a 15 s lease. A recovery worker on every replica claims orders whose lease expired (`SKIP LOCKED`, so never twice) and continues from the stored status. If the owner died waiting on the provider, nobody knows whether the card was charged, so the order becomes `PAYMENT_UNKNOWN`: stock stays held, the client gets `202`, and the worker calls `lookup`. A charge completes the order, a decline releases the stock, and no record leads to a `void` that leaves a tombstone, so a late charge can never land. A checkout replayed meanwhile waits for that answer instead of starting a second saga.

## 6. Choosing where to ship from

The goal is fewest shipments, then least distance, then node id, so answers are deterministic. I use branch-and-bound set cover seeded with the greedy plan, so it is never worse than greedy. It branches on the SKU with the fewest supplying nodes and prunes branches that cannot beat the best plan so far, stopping after 100k steps or 50 ms with `optimal: false`. On 1,000 harness orders greedy split **98.7 %** of orders and this split **57.6 %** (1.59 vs 3.71 shipments); 99.5 % were proven optimal, p95 18 ms. `GET /reservations/{id}/explain` says why each node was chosen.

## 7. Hot products (Level 3)

One row is one lock, so all buyers of a hot product queue behind it. A worker splits any row taking more than `HOT_SKU_HOLDS_PER_SECOND` holds into N `stock_shards`; holds take a shard nobody has locked, and both CHECKs still prevent oversell. When few units remain the shards fold back, so the last units stay first come, first served. With 8 shards: **1.98×** holds/s at the database, **1.33×** end to end on two laptop replicas (CPU-bound in Python), no deadlocks.

## 8. What can fail and how it is handled

| Failure | What happens |
|---|---|
| Two replicas race for the last unit | Exactly one conditional update wins; the other gets 409 (tested: 40 racers, 1 unit) |
| Abandoned cart | The expiry worker releases it about a second after it expires, with no API call |
| Checkout and expiry at once | Both lock the reservation row; the first wins, the other sees the new status |
| `kill -9` at any saga step | Another replica resumes once the lease expires (tested at every crash point) |
| Retry or double click | Same key, same bytes; a duplicate in flight waits for the one answer |
| Replica or Postgres restart | nginx re-sends only undelivered requests; the API answers 503; clients retry with the same key |
| Bug in application code | CHECK constraints reject the write; the harness checks the ledger against the counters |
| Finding out what happened | `/stats`, Prometheus `/metrics`; orders keep their `X-Request-ID`, so recovery logs under it |

## 9. What I left out on purpose

Authentication, multiple currencies, backorders (a cart is reserved whole or refused), and returns and restocking APIs. Database failover: one Postgres is a single point of failure for availability, not correctness; in production I would add a synchronous standby. OpenTelemetry spans, since request ids cover tracing for now. And no message broker: leases and `SKIP LOCKED` already let any replica resume a repeatable step, with one fewer system that could lose or duplicate work.
