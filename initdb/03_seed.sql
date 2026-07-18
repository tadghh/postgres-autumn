-- Demo customer with three buckets that exercise the waterfall:
--   promo   (priority 0, expires in 7 days)  -> spent first
--   monthly (priority 1, resets every cycle) -> spent next
--   topup   (priority 2, never expires)      -> spent last
INSERT INTO customers (id, email) VALUES
    ('11111111-1111-1111-1111-111111111111', 'demo@example.com');

INSERT INTO credit_grants
    (customer_id, source, balance, granted_amount, priority, overage_allowed, reset_interval, next_reset_at, expires_at)
VALUES
    ('11111111-1111-1111-1111-111111111111', 'promo',   50,  50,  0, false, NULL,           NULL,               now() + interval '7 days'),
    ('11111111-1111-1111-1111-111111111111', 'monthly', 100, 100, 1, false, interval '30 days', now() + interval '30 days', NULL),
    ('11111111-1111-1111-1111-111111111111', 'topup',   200, 200, 2, false, NULL,           NULL,               NULL);
