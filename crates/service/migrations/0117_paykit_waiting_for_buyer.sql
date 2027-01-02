-- no-transaction
-- The buyer has not added the seller in their wallet yet: a new value of
-- `orders.paykit_delivery_state` (0045). Paykit sends the request again until
-- its deadline, so `delivered` or `failed` can follow.
-- Additive and rerunnable. The new constraint is added NOT VALID and
-- validated on its own, so the table scan does not block checkout.

BEGIN;
SET LOCAL lock_timeout = '10s';
ALTER TABLE orders DROP CONSTRAINT IF EXISTS orders_paykit_delivery_state_check;
ALTER TABLE orders ADD CONSTRAINT orders_paykit_delivery_state_check
    CHECK (paykit_delivery_state IN ('pending', 'waiting_for_buyer', 'delivered', 'failed'))
    NOT VALID;
COMMIT;

BEGIN;
SET LOCAL lock_timeout = '10s';
ALTER TABLE orders VALIDATE CONSTRAINT orders_paykit_delivery_state_check;
COMMIT;
