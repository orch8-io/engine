-- Rollback for 071_webhook_outbox_dispatch
DROP INDEX IF EXISTS idx_webhook_outbox_due;
ALTER TABLE webhook_outbox DROP COLUMN IF EXISTS claimed_at;
ALTER TABLE webhook_outbox DROP COLUMN IF EXISTS next_attempt_at;
ALTER TABLE webhook_outbox DROP COLUMN IF EXISTS status;
