-- Rollback for 075_api_key_capabilities
ALTER TABLE api_keys DROP COLUMN IF EXISTS capabilities_json;
