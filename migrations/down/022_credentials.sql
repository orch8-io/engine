-- Rollback for 022_credentials
DROP INDEX IF EXISTS idx_credentials_expires;
DROP INDEX IF EXISTS idx_credentials_tenant;
DROP TABLE IF EXISTS credentials CASCADE;
