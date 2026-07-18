#!/usr/bin/env bash
#
# bench.sh — synchronous-deduction throughput benchmark against a throwaway local
#
# Stands up an isolated cluster, loads the ledger schema, builds the Rust bench
# binary, and runs N concurrent workers through the deduction path (a client-driven
# FOR UPDATE transaction spanning multiple joined tables) under two profiles --
# hot (1 customer, contended) and spread (many customers)
#
# Usage:
#   ./bench.sh                          # hot + spread @32 workers, then teardown
#   BENCH_SECS=15 ./bench.sh            # longer sample window
#   BENCH_PROFILES=hot ./bench.sh       # hot profile only
#   KEEP=1 ./bench.sh                   # leave the cluster running for psql
#
# Overridable env: PGPORT BENCH_WORKERS BENCH_SECS BENCH_CUSTOMERS BENCH_PROFILES KEEP
#
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# --- config (env-overridable) -------------------------------------------------
PGDATA="${PGDATA:-$SCRIPT_DIR/pgdata}"
PGPORT="${PGPORT:-5433}"
PGHOST="${PGHOST:-$SCRIPT_DIR/sock}"
PGLOG="$SCRIPT_DIR/pg.log"

export BENCH_WORKERS="${BENCH_WORKERS:-32}"
export BENCH_SECS="${BENCH_SECS:-5}"
export BENCH_CUSTOMERS="${BENCH_CUSTOMERS:-20000}"
export BENCH_PROFILES="${BENCH_PROFILES:-hot,spread}"
KEEP="${KEEP:-0}"

# --- preflight ----------------------------------------------------------------
for bin in initdb pg_ctl psql pg_isready cargo; do
  command -v "$bin" >/dev/null 2>&1 || { echo "error: '$bin' not on PATH" >&2; exit 1; }
done

# --- teardown (runs on any exit) ---------------------------------------------
cleanup() {
  local rc=$?
  if [ "$KEEP" = "1" ]; then
    echo ""
    echo "KEEP=1 — cluster left running:"
    echo "  psql -h $PGHOST -p $PGPORT -U ledger -d ledger"
    echo "  stop it with: pg_ctl -D $PGDATA stop -m fast && rm -rf $PGDATA $PGHOST $PGLOG"
    return "$rc"
  fi
  echo ""
  echo "--- tearing down cluster ---"
  pg_ctl -D "$PGDATA" stop -m fast >/dev/null 2>&1 || true
  rm -rf "$PGDATA" "$PGHOST" "$PGLOG"
  if [ "$rc" -ne 0 ]; then
    echo "(exited with status $rc)"
  fi
  return "$rc"
}
trap cleanup EXIT

mkdir -p "$PGHOST"
if [ ! -f "$PGDATA/PG_VERSION" ]; then
  echo "--- initdb ($PGDATA) ---"
  initdb -D "$PGDATA" -U ledger --auth=trust >/dev/null
fi

echo "--- starting postgres (port $PGPORT, socket $PGHOST) ---"
pg_ctl -D "$PGDATA" \
  -o "-p $PGPORT -k $PGHOST -c listen_addresses='' -c max_connections=200" \
  -l "$PGLOG" start

# wait until it accepts connections
for _ in $(seq 1 30); do
  pg_isready -h "$PGHOST" -p "$PGPORT" -q && break
  sleep 1
done
pg_isready -h "$PGHOST" -p "$PGPORT" -q || { echo "postgres never became ready; see $PGLOG" >&2; exit 1; }

echo "--- $(psql -h "$PGHOST" -p "$PGPORT" -U ledger -d postgres -tAc 'SHOW server_version') (PostgreSQL) ---"

# --- schema -------------------------------------------------------------------
echo "--- loading schema ---"
psql -h "$PGHOST" -p "$PGPORT" -U ledger -d postgres -tAc \
  "SELECT 1 FROM pg_database WHERE datname='ledger'" | grep -q 1 \
  || psql -h "$PGHOST" -p "$PGPORT" -U ledger -d postgres -q -c "CREATE DATABASE ledger"
for f in 01_schema.sql 02_functions.sql 03_seed.sql 04_bench.sql; do
  psql -h "$PGHOST" -p "$PGPORT" -U ledger -d ledger -v ON_ERROR_STOP=1 -q -f "$SCRIPT_DIR/initdb/$f"
done

# --- build --------------------------------------------------------------------
echo "--- building bench ---"
( cd "$SCRIPT_DIR" && cargo build --release  )
BENCH="$SCRIPT_DIR/target/release/ledger-bench"

# --- run ----------------------------------------------------------------------
export DATABASE_URL="host=$PGHOST port=$PGPORT user=ledger dbname=ledger"

echo ""
echo "############ synchronous deduction throughput ############"
"$BENCH"

echo ""
echo "done."
