-- Rollback for 015_checkpoints
DROP INDEX IF EXISTS idx_checkpoints_instance_id;
DROP TABLE IF EXISTS checkpoints CASCADE;
