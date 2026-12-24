-- Rollback for 038_mobile_sync
DROP INDEX IF EXISTS idx_mobile_commands_device_pending;
DROP TABLE IF EXISTS mobile_commands CASCADE;
DROP INDEX IF EXISTS idx_mobile_approvals_device;
DROP INDEX IF EXISTS idx_mobile_approvals_state;
DROP TABLE IF EXISTS mobile_approval_requests CASCADE;
DROP TABLE IF EXISTS mobile_instance_status CASCADE;
DROP TABLE IF EXISTS mobile_devices CASCADE;
