CREATE INDEX IF NOT EXISTS idx_webhook_outbox_parked_delivery
    ON webhook_outbox (delivery_id, created_at DESC, id DESC)
    WHERE status = 'parked' AND delivery_id IS NOT NULL;
