-- Rollback for 021_plugins
DROP INDEX IF EXISTS idx_plugins_tenant;
DROP TABLE IF EXISTS plugins CASCADE;
