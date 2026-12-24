-- Rollback for 045_worker_registrations
DROP INDEX IF EXISTS idx_worker_registrations_last_seen;
DROP TABLE IF EXISTS worker_registrations CASCADE;
