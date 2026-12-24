-- Rollback for 012_create_worker_tasks
DROP INDEX IF EXISTS idx_worker_tasks_heartbeat;
DROP INDEX IF EXISTS idx_worker_tasks_poll;
DROP TABLE IF EXISTS worker_tasks CASCADE;
