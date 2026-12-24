-- Rollback for 049_worker_commands
DROP INDEX IF EXISTS idx_worker_commands_worker;
DROP TABLE IF EXISTS worker_commands CASCADE;
