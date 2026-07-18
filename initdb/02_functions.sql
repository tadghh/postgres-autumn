-- =============================================================================
-- Core operations as plpgsql so each is a single atomic transaction.
-- =============================================================================

-- Lazy reset: refill any of this customer's grants whose reset cycle has elapsed.
-- Called at the start of every read/deduct so the counter is always current
-- without a cron. Logs a 'reset' ledger row for the delta.
CREATE OR REPLACE FUNCTION apply_lazy_resets(p_customer uuid)
RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
    g RECORD;
BEGIN
    FOR g IN
        SELECT * FROM credit_grants
        WHERE customer_id = p_customer
          AND reset_interval IS NOT NULL
          AND next_reset_at IS NOT NULL
          AND next_reset_at <= now()
        FOR UPDATE
    LOOP
        -- Advance the cycle until it's in the future (handles missed periods).
        WHILE g.next_reset_at <= now() LOOP
            g.next_reset_at := g.next_reset_at + g.reset_interval;
        END LOOP;

        INSERT INTO ledger (customer_id, grant_id, amount, reason)
        VALUES (p_customer, g.id, g.granted_amount - g.balance, 'reset');

        UPDATE credit_grants
        SET balance = g.granted_amount, next_reset_at = g.next_reset_at
        WHERE id = g.id;
    END LOOP;
END;
$$;

-- The counter. Aggregate spendable balance over live buckets. This is the
-- fast allow/deny read: positive means the action can proceed.
CREATE OR REPLACE FUNCTION spendable_balance(p_customer uuid)
RETURNS bigint
LANGUAGE plpgsql AS $$
DECLARE
    total bigint;
BEGIN
    PERFORM apply_lazy_resets(p_customer);
    SELECT COALESCE(sum(balance), 0) INTO total
    FROM credit_grants
    WHERE customer_id = p_customer
      AND (expires_at IS NULL OR expires_at > now());
    RETURN total;
END;
$$;

-- Internal waterfall deduction. Locks the customer's live grant rows in priority
-- order (FOR UPDATE serializes concurrent debits for the same customer), then
-- drains them cheapest-first, writing one ledger row per bucket touched.
-- Returns TRUE if the full amount was covered, FALSE (rolled back by caller) if not.
CREATE OR REPLACE FUNCTION _waterfall_deduct(
    p_customer uuid,
    p_amount   bigint,
    p_reason   text,
    p_idem     text,
    p_hold     uuid
) RETURNS boolean
LANGUAGE plpgsql AS $$
DECLARE
    g RECORD;
    remaining bigint := p_amount;
    take bigint;
BEGIN
    PERFORM apply_lazy_resets(p_customer);

    FOR g IN
        SELECT * FROM credit_grants
        WHERE customer_id = p_customer
          AND balance > 0
          AND (expires_at IS NULL OR expires_at > now())
        ORDER BY priority, expires_at NULLS LAST
        FOR UPDATE
    LOOP
        EXIT WHEN remaining <= 0;
        take := LEAST(g.balance, remaining);

        UPDATE credit_grants SET balance = balance - take WHERE id = g.id;
        INSERT INTO ledger (customer_id, grant_id, hold_id, amount, reason, idempotency_key)
        VALUES (p_customer, g.id, p_hold, -take, p_reason,
                -- attach idem key to the first line only; it's a per-request guard
                CASE WHEN remaining = p_amount THEN p_idem ELSE NULL END);

        remaining := remaining - take;
    END LOOP;

    RETURN remaining <= 0;
END;
$$;

-- Public deduction: the counter approves, we record what happened. Atomic.
-- Idempotent: replaying the same key is a no-op that reports success.
-- Returns (ok, balance_after, replayed).
CREATE OR REPLACE FUNCTION deduct(
    p_customer uuid,
    p_amount   bigint,
    p_idem     text DEFAULT NULL
) RETURNS TABLE(ok boolean, balance_after bigint, replayed boolean)
LANGUAGE plpgsql AS $$
DECLARE
    covered boolean;
BEGIN
    IF p_idem IS NOT NULL AND EXISTS (SELECT 1 FROM ledger WHERE idempotency_key = p_idem) THEN
        RETURN QUERY SELECT true, spendable_balance(p_customer), true;
        RETURN;
    END IF;

    covered := _waterfall_deduct(p_customer, p_amount, 'deduct', p_idem, NULL);
    IF NOT covered THEN
        -- Not enough credit: abort so no partial debit lands.
        RAISE EXCEPTION 'INSUFFICIENT_CREDIT' USING ERRCODE = 'check_violation';
    END IF;

    RETURN QUERY SELECT true, spendable_balance(p_customer), false;
END;
$$;

-- --- Lock-and-release (synchronous deduction) ---------------------------------

-- Deduct an up-front estimate and open a hold. This is what stops the "5 parallel
-- sub-agents all read 600 credits and each spend 500" overspend: the credit is
-- gone from the counter the instant the hold opens, before the work runs.
CREATE OR REPLACE FUNCTION open_hold(
    p_customer uuid,
    p_estimate bigint,
    p_idem     text DEFAULT NULL
) RETURNS uuid
LANGUAGE plpgsql AS $$
DECLARE
    h_id uuid;
    covered boolean;
BEGIN
    INSERT INTO holds (customer_id, estimated) VALUES (p_customer, p_estimate)
    RETURNING id INTO h_id;

    covered := _waterfall_deduct(p_customer, p_estimate, 'hold', p_idem, h_id);
    IF NOT covered THEN
        RAISE EXCEPTION 'INSUFFICIENT_CREDIT' USING ERRCODE = 'check_violation';
    END IF;

    RETURN h_id;
END;
$$;

-- Reverse every line of a hold back onto its original grant rows. Used by both
-- release (failure -> full refund) and settle (reverse, then re-deduct actual).
CREATE OR REPLACE FUNCTION _reverse_hold(p_hold uuid)
RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
    line RECORD;
BEGIN
    FOR line IN
        SELECT grant_id, sum(amount) AS net
        FROM ledger
        WHERE hold_id = p_hold AND reason IN ('hold', 'hold_settle')
        GROUP BY grant_id
        HAVING sum(amount) <> 0
    LOOP
        -- amount was negative (a spend); add its absolute value back.
        UPDATE credit_grants SET balance = balance - line.net WHERE id = line.grant_id;
        INSERT INTO ledger (customer_id, grant_id, hold_id, amount, reason)
        SELECT customer_id, line.grant_id, p_hold, -line.net, 'hold_release'
        FROM holds WHERE id = p_hold;
    END LOOP;
END;
$$;

-- Work failed: give all the held credit back.
CREATE OR REPLACE FUNCTION release_hold(p_hold uuid)
RETURNS bigint
LANGUAGE plpgsql AS $$
DECLARE c uuid;
BEGIN
    SELECT customer_id INTO c FROM holds WHERE id = p_hold AND status = 'open' FOR UPDATE;
    IF c IS NULL THEN RAISE EXCEPTION 'HOLD_NOT_OPEN'; END IF;

    PERFORM _reverse_hold(p_hold);
    UPDATE holds SET status = 'released', closed_at = now() WHERE id = p_hold;
    RETURN spendable_balance(c);
END;
$$;

-- Work succeeded: reconcile the estimate to the real cost. Reverse the hold,
-- then deduct the true amount. Net effect is a single correct charge.
CREATE OR REPLACE FUNCTION settle_hold(p_hold uuid, p_actual bigint)
RETURNS bigint
LANGUAGE plpgsql AS $$
DECLARE
    c uuid;
    covered boolean;
BEGIN
    SELECT customer_id INTO c FROM holds WHERE id = p_hold AND status = 'open' FOR UPDATE;
    IF c IS NULL THEN RAISE EXCEPTION 'HOLD_NOT_OPEN'; END IF;

    PERFORM _reverse_hold(p_hold);

    IF p_actual > 0 THEN
        covered := _waterfall_deduct(c, p_actual, 'hold_settle', NULL, p_hold);
        IF NOT covered THEN
            RAISE EXCEPTION 'INSUFFICIENT_CREDIT' USING ERRCODE = 'check_violation';
        END IF;
    END IF;

    UPDATE holds SET status = 'settled', closed_at = now() WHERE id = p_hold;
    RETURN spendable_balance(c);
END;
$$;
