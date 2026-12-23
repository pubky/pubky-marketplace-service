-- The Arbitrum address a USDT payment came from, as Paykit reports it with
-- the transfer. The buyer can choose it for a refund. NULL for every order not
-- paid in USDT and for a payment Paykit names no usable address for. The zero
-- address is never one: money sent there is lost.
-- Additive and rerunnable.

SET LOCAL lock_timeout = '10s';
ALTER TABLE orders ADD COLUMN IF NOT EXISTS payment_address TEXT;
ALTER TABLE orders DROP CONSTRAINT IF EXISTS orders_payment_address_check;
ALTER TABLE orders ADD CONSTRAINT orders_payment_address_check
    CHECK (
        payment_address ~ '^0x[0-9a-f]{40}$'
        AND payment_address <> '0x0000000000000000000000000000000000000000'
    ) NOT VALID;
