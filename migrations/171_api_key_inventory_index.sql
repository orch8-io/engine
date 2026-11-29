-- Match the tenant and sort page cursors by public ID in bytewise order.
CREATE INDEX IF NOT EXISTS idx_api_keys_inventory
    ON api_keys (tenant_id, id COLLATE "C");
