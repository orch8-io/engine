-- Rollback for 055_event_correlation
DROP INDEX IF EXISTS idx_event_waits_correlation;
DROP INDEX IF EXISTS idx_event_waits_block;
DROP TABLE IF EXISTS event_waits CASCADE;
DROP INDEX IF EXISTS idx_event_inbox_received;
DROP INDEX IF EXISTS idx_event_inbox_correlation;
DROP INDEX IF EXISTS idx_event_inbox_identity;
DROP TABLE IF EXISTS event_inbox CASCADE;
