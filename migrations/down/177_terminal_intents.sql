-- Refuse to discard terminal history/dispatch ambiguity. Archive with an
-- explicitly reviewed retention procedure before attempting a downgrade.
DO $$
BEGIN
    IF EXISTS(SELECT 1 FROM terminal_snapshots) OR EXISTS(SELECT 1 FROM terminal_intents) OR EXISTS(SELECT 1 FROM terminal_dispatches) THEN
        RAISE EXCEPTION 'cannot downgrade: retained terminal policy evidence exists';
    END IF;
END;
$$;
DROP TRIGGER terminal_active_dispatch_fence ON task_instances;
DROP TRIGGER terminal_active_delete_fence ON task_instances;
DROP FUNCTION fence_active_terminal_dispatch();
DROP TRIGGER capture_terminal_intents ON task_instances;
DROP FUNCTION capture_terminal_intents();
DROP TABLE terminal_dispatches;
DROP TABLE terminal_intents;
DROP TABLE terminal_snapshots;
