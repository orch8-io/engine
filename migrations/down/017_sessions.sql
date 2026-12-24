-- Rollback for 017_sessions
DROP INDEX IF EXISTS idx_instances_parent;
DROP INDEX IF EXISTS idx_instances_session;
ALTER TABLE task_instances DROP COLUMN IF EXISTS parent_instance_id;
ALTER TABLE task_instances DROP COLUMN IF EXISTS session_id;
DROP INDEX IF EXISTS idx_sessions_tenant_key;
DROP TABLE IF EXISTS sessions CASCADE;
