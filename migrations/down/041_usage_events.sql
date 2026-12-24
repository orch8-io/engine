-- Rollback for 041_usage_events
DROP INDEX IF EXISTS idx_usage_kind_model;
DROP INDEX IF EXISTS idx_usage_tenant_created;
DROP TABLE IF EXISTS usage_events CASCADE;
