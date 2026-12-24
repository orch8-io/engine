-- Rollback for 054_workflow_releases
DROP INDEX IF EXISTS idx_release_decisions_release;
DROP TABLE IF EXISTS release_decisions CASCADE;
DROP INDEX IF EXISTS idx_releases_baseline;
DROP INDEX IF EXISTS idx_releases_tenant;
DROP TABLE IF EXISTS workflow_releases CASCADE;
