-- Rollback for 005_create_rate_limits
DROP TABLE IF EXISTS rate_limits CASCADE;
