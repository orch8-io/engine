-- Rollback for 011_create_cron_schedules
DROP INDEX IF EXISTS idx_cron_next_fire;
DROP TABLE IF EXISTS cron_schedules CASCADE;
