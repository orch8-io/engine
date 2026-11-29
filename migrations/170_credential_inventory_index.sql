-- Keep cursor seeks in bytewise ID order regardless of the database collation.
CREATE INDEX IF NOT EXISTS idx_credentials_inventory
    ON credentials (id COLLATE "C");
