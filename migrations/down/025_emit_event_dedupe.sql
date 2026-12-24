-- Rollback for 025_emit_event_dedupe
DROP INDEX IF EXISTS emit_event_dedupe_created_at_idx;
DROP TABLE IF EXISTS emit_event_dedupe CASCADE;
