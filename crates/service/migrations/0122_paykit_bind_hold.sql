-- When the hold that a Paykit request was bound with ends, and the invoice of
-- that request. A request chosen after a refused one had to fit the hold the
-- order kept, which its prepare expiry and payment window alone don't tell.
-- The hold counts only while the order is on that invoice: an older service
-- running beside this one binds the next request without touching either.
-- NULL for an order without such a request and for one bound before this
-- migration.
-- Additive and rerunnable.

SET LOCAL lock_timeout = '10s';
ALTER TABLE orders
    ADD COLUMN IF NOT EXISTS paykit_bind_hold_expires_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS paykit_bind_hold_invoice_id UUID;
