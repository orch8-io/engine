-- Remove deadline registrations/projections after restoring the legacy safety sweep.
DO $$ BEGIN
    IF to_regclass('engine_release_activation') IS NOT NULL THEN
        IF EXISTS (SELECT 1 FROM engine_release_activation WHERE active) THEN
            RAISE EXCEPTION 'cannot remove release migration 176 while the writer protocol is active';
        END IF;
    END IF;
END $$;
DROP TRIGGER clear_inactive_instance_deadlines ON task_instances;
DROP FUNCTION clear_inactive_instance_deadlines();
DROP TABLE instance_deadlines;
DROP INDEX idx_task_instances_waiting_deadline;
ALTER TABLE task_instances DROP COLUMN deadline_at;
