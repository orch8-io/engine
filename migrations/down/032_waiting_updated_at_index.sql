-- Rollback for 032_waiting_updated_at_index
DROP INDEX IF EXISTS idx_task_instances_waiting_updated;
