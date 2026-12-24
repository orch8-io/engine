-- Rollback for 010_add_concurrency_and_idempotency
DROP INDEX IF EXISTS idx_instances_idempotency;
DROP INDEX IF EXISTS idx_instances_concurrency;
ALTER TABLE task_instances DROP COLUMN IF EXISTS idempotency_key;
ALTER TABLE task_instances DROP COLUMN IF EXISTS max_concurrency;
ALTER TABLE task_instances DROP COLUMN IF EXISTS concurrency_key;
