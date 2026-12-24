-- Rollback for 031_emit_dedupe_child_fk
ALTER TABLE emit_event_dedupe
    DROP CONSTRAINT IF EXISTS fk_emit_dedupe_child_instance;
