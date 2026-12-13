CREATE TRIGGER IF NOT EXISTS reject_retired_instance BEFORE INSERT ON task_instances
WHEN EXISTS (SELECT 1 FROM retired_instance_ids WHERE instance_id=NEW.id)
BEGIN
    SELECT RAISE(ABORT, 'retired instance id');
END;
CREATE TRIGGER IF NOT EXISTS retire_instance AFTER DELETE ON task_instances
BEGIN
    SELECT RAISE(ABORT, 'unresolved terminal evidence') WHERE EXISTS (SELECT 1 FROM terminal_intents WHERE tenant_id=OLD.tenant_id AND instance_id=OLD.id AND status <> 'done') OR EXISTS (SELECT 1 FROM terminal_dispatches WHERE tenant_id=OLD.tenant_id AND instance_id=OLD.id AND status <> 'done');
    INSERT INTO retired_instance_ids VALUES (OLD.id);
    DELETE FROM terminal_dispatches WHERE tenant_id=OLD.tenant_id AND instance_id=OLD.id;
    DELETE FROM terminal_intents WHERE tenant_id=OLD.tenant_id AND instance_id=OLD.id;
    DELETE FROM terminal_snapshots WHERE tenant_id=OLD.tenant_id AND instance_id=OLD.id;
    DELETE FROM instance_tx_receipts WHERE tenant_id=OLD.tenant_id AND instance_id=OLD.id;
    DELETE FROM instance_events WHERE tenant_id=OLD.tenant_id AND instance_id=OLD.id;
END;
