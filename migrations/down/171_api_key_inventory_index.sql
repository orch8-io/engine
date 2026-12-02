-- Undo migration 171 api key inventory index.
DROP INDEX IF EXISTS idx_api_keys_inventory;
