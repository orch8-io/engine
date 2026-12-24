-- Rollback for 020_triggers
DROP INDEX IF EXISTS idx_triggers_tenant;
DROP TABLE IF EXISTS triggers CASCADE;
