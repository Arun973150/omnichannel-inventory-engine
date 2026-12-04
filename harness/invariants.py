"""Check the system's promises against the database and the payment provider.

Run after a load or chaos run. With --settle it first waits until every order
is final and every abandoned hold has expired, then checks:

  conservation       sold + reserved + available + safety == initial units, on every
                     (sku, node), with available never negative
  no_oversell        reserved + sold <= on_hand - safety_stock on every (sku, node),
                     and every shard stays within what it was allotted
  ledger_matches     the append-only ledger explains every counter exactly, per row
                     and per shard, and each row's `allotted` matches its shards
  shipped_from_stock every (sku, node) shipped exactly what it sold: nothing was
                     allocated to a node that did not hold it
  sagas_finished     no order is left in a non-final state
  no_leaked_holds    reserved == units in still-held reservations (0 once settled)
  sold_equals_shipped units sold == units in shipments == units in consumed holds
  money_matches      captured charges == confirmed orders, same amounts
  single_confirm     no order was confirmed twice
  replay_safe        every finished checkout key points at exactly one order

    uv run python -m harness.invariants --settle 120
"""

import argparse
import asyncio
import json
import time
from pathlib import Path

import httpx
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, create_async_engine

from harness.common import DATABASE_URL, INITIAL_SNAPSHOT, PAYMENTS_URL

ACTIVE = "('PAYMENT_PENDING', 'PAYMENT_UNKNOWN', 'PAID')"

# Per (sku, node): the row plus all of its hot-SKU shards.
TOTALS = """
    SELECT s.sku, s.node_id, s.on_hand, s.safety_stock,
           s.reserved + coalesce(sum(h.reserved), 0) AS reserved,
           s.sold + coalesce(sum(h.sold), 0) AS sold
    FROM stock s LEFT JOIN stock_shards h USING (sku, node_id)
    GROUP BY s.sku, s.node_id"""


async def scalar(conn: AsyncConnection, sql: str) -> int:
    return int(await conn.scalar(text(sql)) or 0)


async def wait_until_settled(conn: AsyncConnection, timeout_s: float) -> float:
    started = time.monotonic()
    while time.monotonic() - started < timeout_s:
        active = await scalar(conn, f"SELECT count(*) FROM orders WHERE status IN {ACTIVE}")
        held = await scalar(conn, "SELECT count(*) FROM reservations WHERE status = 'HELD'")
        await conn.commit()
        if active == 0 and held == 0:
            return round(time.monotonic() - started, 1)
        await asyncio.sleep(2)
    raise SystemExit(f"not settled after {timeout_s}s")


async def check(
    conn: AsyncConnection, payments_url: str, initial: dict[str, int] | None
) -> dict[str, tuple[bool, str]]:
    results: dict[str, tuple[bool, str]] = {}

    if initial is not None:
        rows = await conn.execute(
            text(
                "SELECT sku || '@' || node_id, on_hand, safety_stock, reserved, sold "
                f"FROM ({TOTALS}) t"
            )
        )
        broken = 0
        for key, on_hand, safety, reserved, sold in rows:
            available = max(on_hand - safety, 0) - reserved - sold  # what can still be sold
            kept_back = on_hand - max(on_hand - safety, 0)  # safety stock never sold online
            if available < 0 or sold + reserved + available + kept_back != initial.pop(key, -1):
                broken += 1
        broken += len(initial)  # rows that vanished
        results["conservation"] = (broken == 0, f"{broken} rows broken")

    over = await scalar(
        conn,
        f"SELECT count(*) FROM ({TOTALS}) t "
        "WHERE reserved + sold > GREATEST(on_hand - safety_stock, 0)",
    )
    over_shards = await scalar(
        conn, "SELECT count(*) FROM stock_shards WHERE reserved + sold > allotted"
    )
    results["no_oversell"] = (
        over == over_shards == 0,
        f"{over} (sku, node) over, {over_shards} shards over",
    )

    drift = await scalar(
        conn,
        """
        SELECT count(*) FROM (
            SELECT sku, node_id, -1 AS shard, reserved, sold FROM stock
            UNION ALL SELECT sku, node_id, shard, reserved, sold FROM stock_shards
        ) c
        FULL JOIN (
            SELECT sku, node_id, coalesce(shard, -1) AS shard, sum(d_reserved) r, sum(d_sold) d
            FROM stock_ledger GROUP BY 1, 2, 3
        ) l USING (sku, node_id, shard)
        WHERE coalesce(c.reserved, 0) <> coalesce(l.r, 0)
           OR coalesce(c.sold, 0) <> coalesce(l.d, 0)""",
    )
    allotment = await scalar(
        conn,
        """
        SELECT count(*) FROM stock s
        WHERE s.allotted <> (SELECT coalesce(sum(h.allotted), 0) FROM stock_shards h
                             WHERE h.sku = s.sku AND h.node_id = s.node_id)""",
    )
    results["ledger_matches"] = (
        drift == allotment == 0,
        f"{drift} rows/shards drift, {allotment} allotments off",
    )

    active = await scalar(conn, f"SELECT count(*) FROM orders WHERE status IN {ACTIVE}")
    results["sagas_finished"] = (active == 0, f"{active} unfinished")

    reserved = await scalar(conn, f"SELECT coalesce(sum(reserved), 0) FROM ({TOTALS}) t")
    holding = await scalar(
        conn,
        """
        SELECT coalesce(sum(l.qty), 0) FROM reservation_lines l
        JOIN reservations r ON r.id = l.reservation_id
        WHERE r.status IN ('HELD', 'CHECKING_OUT')""",
    )
    results["no_leaked_holds"] = (reserved == holding, f"reserved={reserved} held={holding}")

    sold = await scalar(conn, f"SELECT coalesce(sum(sold), 0) FROM ({TOTALS}) t")
    shipped = await scalar(conn, "SELECT coalesce(sum(qty), 0) FROM shipment_lines")
    consumed = await scalar(
        conn,
        """
        SELECT coalesce(sum(l.qty), 0) FROM reservation_lines l
        JOIN reservations r ON r.id = l.reservation_id WHERE r.status = 'CONSUMED'""",
    )
    ok = sold == shipped == consumed
    results["sold_equals_shipped"] = (ok, f"sold={sold} shipped={shipped} consumed={consumed}")

    mismatched = await scalar(
        conn,
        f"""
        SELECT count(*) FROM ({TOTALS}) t
        FULL JOIN (SELECT l.sku, s.node_id, sum(l.qty) AS qty
                   FROM shipment_lines l JOIN shipments s ON s.id = l.shipment_id
                   GROUP BY l.sku, s.node_id) x USING (sku, node_id)
        WHERE coalesce(t.sold, 0) <> coalesce(x.qty, 0)""",
    )
    results["shipped_from_stock"] = (mismatched == 0, f"{mismatched} (sku, node) mismatched")

    twice = await scalar(
        conn,
        """
        SELECT count(*) FROM (SELECT order_id FROM order_events WHERE to_status = 'CONFIRMED'
                              GROUP BY order_id HAVING count(*) > 1) d""",
    )
    results["single_confirm"] = (twice == 0, f"{twice} orders confirmed twice")

    keys = await scalar(
        conn,
        """
        SELECT count(*) FROM idempotency_keys k
        WHERE k.endpoint = 'POST /checkout' AND k.status = 'DONE' AND k.order_id IS NOT NULL
          AND NOT EXISTS (SELECT 1 FROM orders o WHERE o.id = k.order_id)""",
    )
    results["replay_safe"] = (keys == 0, f"{keys} keys without their order")

    rows = await conn.execute(
        text("SELECT id::text, amount_minor FROM orders WHERE status = 'CONFIRMED'")
    )
    confirmed = dict(rows.all())
    async with httpx.AsyncClient(base_url=payments_url, timeout=10) as client:
        ledger = (await client.get("/ledger")).json()
    captured = {
        k: c["amount_minor"] for k, c in ledger["charges"].items() if c["status"] == "succeeded"
    }
    missing = len(set(confirmed) - set(captured))
    extra = len(set(captured) - set(confirmed))
    wrong = sum(captured[k] != confirmed[k] for k in set(captured) & set(confirmed))
    results["money_matches"] = (
        missing == extra == wrong == 0,
        f"confirmed={len(confirmed)} captured={len(captured)} missing={missing} "
        f"extra={extra} wrong_amount={wrong} late_refused={len(ledger['late_refused'])}",
    )
    return results


async def main(args: argparse.Namespace) -> int:
    engine = create_async_engine(args.database_url)
    async with engine.connect() as conn:
        settled = await wait_until_settled(conn, args.settle) if args.settle else None
        results = await check(conn, args.payments, args.initial)
        summary = await conn.execute(text("SELECT status, count(*) FROM orders GROUP BY status"))
        orders = dict(summary.all())
    await engine.dispose()

    width = max(map(len, results))
    for name, (ok, detail) in results.items():
        print(f"{'PASS' if ok else 'FAIL'}  {name:<{width}}  {detail}")
    print(json.dumps({"settled_after_s": settled, "orders": orders}))
    return 0 if all(ok for ok, _ in results.values()) else 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--snapshot", default=INITIAL_SNAPSHOT, help="written by datagen")
    parser.add_argument("--database-url", default=DATABASE_URL)
    parser.add_argument("--payments", default=PAYMENTS_URL)
    parser.add_argument("--settle", type=float, default=0, help="seconds to wait for quiescence")
    cli = parser.parse_args()
    snapshot = Path(cli.snapshot)
    cli.initial = json.loads(snapshot.read_text()) if snapshot.exists() else None
    raise SystemExit(asyncio.run(main(cli)))
