-- Rollback for 018_task_queue_routing
DROP INDEX IF EXISTS idx_worker_tasks_queue;
ALTER TABLE worker_tasks DROP COLUMN IF EXISTS queue_name;
