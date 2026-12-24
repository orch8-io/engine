-- Rollback for 047_webhook_outbox
DROP INDEX IF EXISTS idx_webhook_outbox_created;
DROP TABLE IF EXISTS webhook_outbox CASCADE;
