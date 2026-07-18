-- =============================================================================
-- Extra tables so the benchmark's deduction spans MULTIPLE tables and needs a
-- JOIN, reproducing the article's:
--   "once you add additional balances like rollovers, you span multiple tables
--    and need joins, which limits concurrency further."
--
-- plan config is joined into the locked read; rollover balances live in their own
-- table and are locked in the same transaction as the credit grants.
-- =============================================================================

CREATE TABLE IF NOT EXISTS plans (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    name            text NOT NULL,
    overage_allowed boolean NOT NULL DEFAULT false
);

ALTER TABLE customers ADD COLUMN IF NOT EXISTS plan_id uuid REFERENCES plans(id);

-- A second balance source in its own table (the rollover bucket).
CREATE TABLE IF NOT EXISTS rollover_grants (
    id           uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    customer_id  uuid NOT NULL REFERENCES customers(id),
    balance      bigint NOT NULL CHECK (balance >= 0),
    priority     int NOT NULL,
    expires_at   timestamptz
);
CREATE INDEX IF NOT EXISTS rollover_grants_cust ON rollover_grants (customer_id, priority);

-- Keep the deduction's locked reads index-driven (no seq scans), matching a tuned
-- production system. Partial on the live-balance predicate the waterfall filters
-- by, so the index only carries spendable rows. (Each added index also costs a bit
-- on every INSERT/UPDATE to the table -- the write-amplification tradeoff.)
--   credit_grants (customer_id, priority)   already exists from 01_schema.sql
--   rollover_grants (customer_id, priority)  is rollover_grants_cust above
--   *.id primary keys                        cover the UPDATE ... WHERE id = $ path
CREATE INDEX IF NOT EXISTS credit_grants_live
    ON credit_grants (customer_id, priority) WHERE balance > 0;
CREATE INDEX IF NOT EXISTS rollover_grants_live
    ON rollover_grants (customer_id, priority) WHERE balance > 0;
