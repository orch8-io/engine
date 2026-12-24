-- Rollback for 040_rollback_policy_columns
ALTER TABLE rollback_policies DROP COLUMN IF EXISTS webhook_url;
ALTER TABLE rollback_policies DROP COLUMN IF EXISTS confirmation_window_secs;
ALTER TABLE rollback_policies DROP COLUMN IF EXISTS cooldown_secs;
