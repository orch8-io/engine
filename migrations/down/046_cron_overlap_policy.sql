-- Rollback for 046_cron_overlap_policy
ALTER TABLE cron_schedules DROP COLUMN IF EXISTS last_skipped_at;
ALTER TABLE cron_schedules DROP COLUMN IF EXISTS skipped_fires;
ALTER TABLE cron_schedules DROP COLUMN IF EXISTS overlap_policy;
