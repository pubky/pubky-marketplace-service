-- no-transaction
-- Which other orders show a USDT transfer: looked up on every report, review
-- decision and refund of an order paid in USDT through Paykit. Partial, so it
-- holds only those orders. The hash is null on orders that didn't keep it.
CREATE INDEX CONCURRENTLY orders_usdt_transfer_idx
    ON orders (lower(paykit_observation->>'txid'))
    WHERE payment_asset = 'USDT' AND payment_method = 'paykit'
