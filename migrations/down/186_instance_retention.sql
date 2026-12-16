-- Remove instance retention guards only before activation and the first retirement.
DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM engine_release_activation WHERE active)
       OR EXISTS (SELECT 1 FROM retired_instance_ids) THEN
        RAISE EXCEPTION 'cannot discard active retention guards or retired instance identities';
    END IF;
END $$;
DROP TRIGGER enforce_instance_retention ON task_instances;
DROP FUNCTION enforce_instance_retention();
DROP TABLE retired_instance_ids;
