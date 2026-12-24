-- Rollback for 070_reaper_running_updated_at_index
DROP INDEX IF EXISTS idx_task_instances_running_updated;
