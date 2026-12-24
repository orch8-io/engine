-- Rollback for 043_instance_budget
ALTER TABLE task_instances DROP COLUMN IF EXISTS budget;
