#!/usr/bin/env bash
# Full stress + chaos run against the real stack (2 replicas, nginx, Postgres).
#
#   ./harness/run_all.sh            # 5,000 orders, chaos for 60 s
#   ORDERS=1000 ./harness/run_all.sh
#
# Exits non-zero if any invariant fails or any idempotent replay differs.
set -euo pipefail
cd "$(dirname "$0")/.."

ORDERS=${ORDERS:-5000}
CONCURRENCY=${CONCURRENCY:-200}
CHAOS_SECONDS=${CHAOS_SECONDS:-60}
# Short holds so abandoned carts expire within the run.
export HOLD_TTL_SECONDS=${HOLD_TTL_SECONDS:-20}

step() { printf '\n== %s\n' "$*"; }

step "stack up"
docker compose up -d --build --wait

step "seed data"
uv run python -m harness.datagen
curl -fsS -X POST http://localhost:8099/admin/reset >/dev/null

step "load ($ORDERS orders, concurrency $CONCURRENCY) with chaos"
uv run python -m harness.chaos --duration "$CHAOS_SECONDS" &
chaos=$!
trap 'kill $chaos 2>/dev/null || true; docker unpause inventory-payments-1 >/dev/null 2>&1 || true' EXIT
load_status=0
uv run python -m harness.load --orders "$ORDERS" --concurrency "$CONCURRENCY" || load_status=$?
wait $chaos || true

step "invariants (after holds expire and sagas settle)"
uv run python -m harness.invariants --settle 180

step "allocation benchmark"
uv run python -m harness.bench_allocation --orders 1000

exit $load_status
