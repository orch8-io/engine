-- Rollback for 052_step_logs
DROP INDEX IF EXISTS idx_step_logs_instance;
DROP TABLE IF EXISTS step_logs CASCADE;
