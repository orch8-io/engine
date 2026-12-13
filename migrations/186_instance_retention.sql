-- Retain only a UUID tombstone once settled evidence reaches instance retention.
CREATE TABLE retired_instance_ids (instance_id UUID PRIMARY KEY);
-- Reserve identities already purged by older binaries without discarding
-- historical evidence that may still need reconciliation.
INSERT INTO retired_instance_ids(instance_id)
SELECT DISTINCT evidence.instance_id FROM (
    SELECT instance_id FROM instance_events
    UNION ALL SELECT instance_id FROM instance_tx_receipts
    UNION ALL SELECT instance_id FROM terminal_snapshots
) evidence WHERE NOT EXISTS (SELECT 1 FROM task_instances WHERE id=evidence.instance_id);
CREATE FUNCTION enforce_instance_retention() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF EXISTS (SELECT 1 FROM retired_instance_ids WHERE instance_id=NEW.id) THEN
            RAISE EXCEPTION 'retired instance id';
        END IF;
        RETURN NEW;
    END IF;
    IF EXISTS (SELECT 1 FROM terminal_intents WHERE tenant_id=OLD.tenant_id AND instance_id=OLD.id AND status <> 'done') OR EXISTS (SELECT 1 FROM terminal_dispatches WHERE tenant_id=OLD.tenant_id AND instance_id=OLD.id AND status <> 'done') THEN
        RAISE EXCEPTION 'unresolved terminal evidence';
    END IF;
    INSERT INTO retired_instance_ids VALUES (OLD.id);
    DELETE FROM terminal_dispatches WHERE tenant_id=OLD.tenant_id AND instance_id=OLD.id;
    DELETE FROM terminal_intents WHERE tenant_id=OLD.tenant_id AND instance_id=OLD.id;
    DELETE FROM terminal_snapshots WHERE tenant_id=OLD.tenant_id AND instance_id=OLD.id;
    DELETE FROM instance_tx_receipts WHERE tenant_id=OLD.tenant_id AND instance_id=OLD.id;
    DELETE FROM instance_events WHERE tenant_id=OLD.tenant_id AND instance_id=OLD.id;
    RETURN OLD;
END;
$$;
-- AFTER INSERT runs after a concurrent delete releases the unique index entry.
CREATE TRIGGER enforce_instance_retention AFTER INSERT OR DELETE ON task_instances
FOR EACH ROW EXECUTE FUNCTION enforce_instance_retention();
