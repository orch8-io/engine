-- Remove durable await registration triggers and tables only when no retained wait evidence exists.
DO $$ BEGIN
    IF to_regclass('engine_release_activation') IS NOT NULL THEN
        IF EXISTS (SELECT 1 FROM engine_release_activation WHERE active) THEN
            RAISE EXCEPTION 'cannot remove release migration 178 while the writer protocol is active';
        END IF;
    END IF;
    IF EXISTS (SELECT 1 FROM instance_awaits) THEN
        RAISE EXCEPTION 'archive durable await records before removing generation fencing';
    END IF;
END $$;
DROP TRIGGER IF EXISTS task_instances_cancel_inactive_awaits ON task_instances;
DROP FUNCTION IF EXISTS cancel_inactive_instance_awaits();
DROP TABLE IF EXISTS instance_awaits;
