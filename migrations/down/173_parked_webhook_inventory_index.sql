-- Undo migration 173 parked webhook inventory index.
DROP INDEX IF EXISTS idx_webhook_outbox_parked_inventory;
