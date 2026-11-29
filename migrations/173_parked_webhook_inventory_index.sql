CREATE INDEX IF NOT EXISTS idx_webhook_outbox_parked_inventory
    ON webhook_outbox (id) WHERE status = 'parked';
