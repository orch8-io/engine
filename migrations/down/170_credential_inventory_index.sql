-- Undo migration 170 credential inventory index.
DROP INDEX IF EXISTS idx_credentials_inventory;
