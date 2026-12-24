-- Rollback for 053_webhook_delivery_attempts
ALTER TABLE webhook_outbox DROP COLUMN IF EXISTS delivery_id;
DROP INDEX IF EXISTS idx_webhook_attempts_time;
DROP INDEX IF EXISTS idx_webhook_attempts_delivery;
DROP TABLE IF EXISTS webhook_delivery_attempts CASCADE;
