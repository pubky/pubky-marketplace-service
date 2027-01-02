-- Both Bitcoin-only and Paykit requests can be denominated in BTC.
-- Existing attempts did not record the buyer's choice. Leave them NULL.
SET LOCAL lock_timeout = '10s';
ALTER TABLE paykit_superseded_attempts ADD COLUMN IF NOT EXISTS bound_method TEXT;
ALTER TABLE paykit_superseded_attempts
    DROP CONSTRAINT IF EXISTS paykit_superseded_attempts_bound_method_check;
ALTER TABLE paykit_superseded_attempts
    ADD CONSTRAINT paykit_superseded_attempts_bound_method_check
    CHECK (bound_method IN ('bitcoin', 'paykit')) NOT VALID;
