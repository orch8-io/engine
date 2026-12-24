-- Rollback for 016_audit_log
DROP INDEX IF EXISTS idx_audit_log_tenant;
DROP INDEX IF EXISTS idx_audit_log_instance;
DROP TABLE IF EXISTS audit_log CASCADE;
