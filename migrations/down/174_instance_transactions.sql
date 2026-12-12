-- Retained events/receipts must be explicitly archived before downgrade.
DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM instance_events) OR EXISTS (SELECT 1 FROM instance_tx_receipts) THEN
        RAISE EXCEPTION 'cannot downgrade with retained instance transaction evidence';
    END IF;
END $$;
DROP TABLE instance_tx_receipts;
DROP TABLE instance_events;
DROP TABLE instance_tx_heads;

DROP TRIGGER task_instances_mutation_version ON task_instances;
DROP FUNCTION advance_instance_mutation_version();
ALTER TABLE task_instances DROP COLUMN mutation_version;
