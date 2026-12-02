-- Undo migration 172 parked webhook delivery lookup.
DROP INDEX IF EXISTS idx_webhook_outbox_parked_delivery;
