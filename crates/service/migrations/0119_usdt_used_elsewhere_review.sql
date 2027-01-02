-- `used_elsewhere`: a USDT transfer that already paid for something else, so it
-- cannot pay this order. The seller decides, as for the wrong amount.
-- The reason is written on the payment (0052) and on its
-- `bitcoin_manual_review` notification (0048). Both checks only widen, so no
-- existing row needs a scan. Additive and rerunnable.

SET LOCAL lock_timeout = '10s';
ALTER TABLE payments DROP CONSTRAINT IF EXISTS payments_review_reason_check;
ALTER TABLE payments ADD CONSTRAINT payments_review_reason_check
    CHECK (
        review_reason IS NULL OR review_reason IN (
            'late_settlement', 'refund_required', 'amount_mismatch',
            'used_elsewhere', 'unpinned_legacy', 'upstream_inconsistent'
        )
    ) NOT VALID;
ALTER TABLE notifications DROP CONSTRAINT IF EXISTS notifications_review_reason_check;
ALTER TABLE notifications ADD CONSTRAINT notifications_review_reason_check
    CHECK (
        review_reason IS NULL OR review_reason IN (
            'late_settlement', 'amount_mismatch', 'used_elsewhere',
            'confirmation_failed', 'seller_confirmation_window_elapsed',
            'seller_response_overdue'
        )
    ) NOT VALID;
