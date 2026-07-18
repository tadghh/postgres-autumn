-- =============================================================================
-- Quota-based billing on Postgres only.
--
--   counter  = spendable_balance(): aggregate over live grant rows (the access decision)
--   ledger   = append-only record of every balance change, the source of truth
--
-- Every deduction is ONE transaction: decrement grant rows + insert ledger rows,
-- commit together or not at all. Per-customer serialization comes from
-- SELECT ... FOR UPDATE on the grant rows (article's "lock the rows on read").
-- =============================================================================

CREATE EXTENSION IF NOT EXISTS pgcrypto;  -- gen_random_uuid()

-- -----------------------------------------------------------------------------
CREATE TABLE customers (
    id          uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    email       text UNIQUE NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now()
);

-- Each "bucket" of credits is its own row: its own balance, waterfall priority,
-- reset cycle and expiry. The counter aggregates over these.
CREATE TABLE credit_grants (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    customer_id     uuid NOT NULL REFERENCES customers(id),
    source          text NOT NULL,               -- 'monthly' | 'topup' | 'promo'
    balance         bigint NOT NULL CHECK (balance >= 0),
    granted_amount  bigint NOT NULL,             -- what a reset refills to
    priority        int NOT NULL,                -- lower = spent first (waterfall)
    overage_allowed boolean NOT NULL DEFAULT false,
    reset_interval  interval,                    -- NULL = one-shot, never resets
    next_reset_at   timestamptz,                 -- when the balance refills
    expires_at      timestamptz,                 -- when the bucket disappears
    created_at      timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX ON credit_grants (customer_id, priority);
CREATE INDEX ON credit_grants (next_reset_at) WHERE next_reset_at IS NOT NULL;

-- Lock-and-release holds for synchronous deduction (up-front estimate).
CREATE TABLE holds (
    id           uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    customer_id  uuid NOT NULL REFERENCES customers(id),
    estimated    bigint NOT NULL,
    status       text NOT NULL DEFAULT 'open',   -- 'open' | 'settled' | 'released'
    created_at   timestamptz NOT NULL DEFAULT now(),
    closed_at    timestamptz
);

-- Append-only. One row per balance change, signed: negative = spend, positive = grant/refund.
CREATE TABLE ledger (
    id               bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    customer_id      uuid NOT NULL REFERENCES customers(id),
    grant_id         uuid REFERENCES credit_grants(id),
    hold_id          uuid REFERENCES holds(id),
    amount           bigint NOT NULL,            -- signed delta applied to the grant
    reason           text NOT NULL,              -- 'deduct'|'hold'|'hold_release'|'hold_settle'|'reset'|'grant'
    idempotency_key  text,                       -- de-dupes retried requests
    created_at       timestamptz NOT NULL DEFAULT now()
);
-- Same idempotency key can never be applied twice.
CREATE UNIQUE INDEX ledger_idem_key ON ledger (idempotency_key) WHERE idempotency_key IS NOT NULL;
CREATE INDEX ON ledger (customer_id, created_at);
CREATE INDEX ON ledger (hold_id) WHERE hold_id IS NOT NULL;
