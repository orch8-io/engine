-- Compatibility semantic events are part of the originating SQL statement.
-- SQLite serializes writers before INSERT/UPDATE; no FK lock-upgrade window.
CREATE TRIGGER IF NOT EXISTS bridge_compat_instance_state
AFTER UPDATE OF state,next_fire_at ON task_instances FOR EACH ROW
WHEN (NEW.state IS NOT OLD.state OR NEW.next_fire_at IS NOT OLD.next_fire_at)
 AND NOT EXISTS(SELECT 1 FROM instance_tx_active WHERE instance_id=NEW.id)
BEGIN
    INSERT INTO instance_tx_heads(instance_id,version,sequence) VALUES(NEW.id,MAX(NEW.mutation_version,OLD.mutation_version+1),0)
        ON CONFLICT(instance_id) DO UPDATE SET version=MAX(instance_tx_heads.version,excluded.version);
    UPDATE instance_tx_heads SET sequence=sequence+1 WHERE instance_id=NEW.id;
    INSERT INTO instance_events(tenant_id,instance_id,sequence,operation_id,record)
        SELECT NEW.tenant_id,NEW.id,h.sequence,op.operation,json_object(
            'tenant_id',NEW.tenant_id,'instance_id',NEW.id,'sequence',h.sequence,
            'schema_version',1,'operation_id',op.operation,'kind','state_changed',
            'created_at',strftime('%Y-%m-%dT%H:%M:%fZ','now'),'payload',json(json_object('source','storage_compat','from',OLD.state,'to',NEW.state,'next_fire_changed',json(CASE WHEN NEW.next_fire_at IS NOT OLD.next_fire_at THEN 'true' ELSE 'false' END))))
        FROM instance_tx_heads h CROSS JOIN (SELECT lower(hex(randomblob(4)))||'-'||lower(hex(randomblob(2)))||'-4'||substr(lower(hex(randomblob(2))),2)||'-8'||substr(lower(hex(randomblob(2))),2)||'-'||lower(hex(randomblob(6))) AS operation) op
        WHERE h.instance_id=NEW.id;
END;

CREATE TRIGGER IF NOT EXISTS bridge_compat_instance_context
AFTER UPDATE OF context ON task_instances FOR EACH ROW
WHEN NEW.context IS NOT OLD.context
 AND NOT EXISTS(SELECT 1 FROM instance_tx_active WHERE instance_id=NEW.id)
BEGIN
    INSERT INTO instance_tx_heads(instance_id,version,sequence) VALUES(NEW.id,MAX(NEW.mutation_version,OLD.mutation_version+1),0)
        ON CONFLICT(instance_id) DO UPDATE SET version=MAX(instance_tx_heads.version,excluded.version);
    UPDATE instance_tx_heads SET sequence=sequence+1 WHERE instance_id=NEW.id;
    INSERT INTO instance_events(tenant_id,instance_id,sequence,operation_id,record)
        SELECT NEW.tenant_id,NEW.id,h.sequence,op.operation,json_object(
            'tenant_id',NEW.tenant_id,'instance_id',NEW.id,'sequence',h.sequence,
            'schema_version',1,'operation_id',op.operation,'kind','context_changed',
            'created_at',strftime('%Y-%m-%dT%H:%M:%fZ','now'),'payload',json(json_object('source','storage_compat')))
        FROM instance_tx_heads h CROSS JOIN (SELECT lower(hex(randomblob(4)))||'-'||lower(hex(randomblob(2)))||'-4'||substr(lower(hex(randomblob(2))),2)||'-8'||substr(lower(hex(randomblob(2))),2)||'-'||lower(hex(randomblob(6))) AS operation) op
        WHERE h.instance_id=NEW.id;
END;

CREATE TRIGGER IF NOT EXISTS bridge_compat_output_insert
AFTER INSERT ON block_outputs FOR EACH ROW
WHEN NOT EXISTS(SELECT 1 FROM instance_tx_active WHERE instance_id=NEW.instance_id)
BEGIN
    UPDATE task_instances SET mutation_version=mutation_version+1 WHERE id=NEW.instance_id;
    INSERT INTO instance_tx_heads(instance_id,version,sequence) VALUES(NEW.instance_id,(SELECT mutation_version FROM task_instances WHERE id=NEW.instance_id),0)
        ON CONFLICT(instance_id) DO UPDATE SET version=MAX(instance_tx_heads.version,excluded.version);
    UPDATE instance_tx_heads SET sequence=sequence+1 WHERE instance_id=NEW.instance_id;
    INSERT INTO instance_events(tenant_id,instance_id,sequence,operation_id,record)
        SELECT (SELECT tenant_id FROM task_instances WHERE id=NEW.instance_id),NEW.instance_id,h.sequence,op.operation,json_object(
            'tenant_id',(SELECT tenant_id FROM task_instances WHERE id=NEW.instance_id),'instance_id',NEW.instance_id,'sequence',h.sequence,
            'schema_version',1,'operation_id',op.operation,'kind','output_saved',
            'created_at',strftime('%Y-%m-%dT%H:%M:%fZ','now'),'payload',json(json_object('source','storage_compat','block_id',NEW.block_id,'output_id',NEW.id)))
        FROM instance_tx_heads h CROSS JOIN (SELECT lower(hex(randomblob(4)))||'-'||lower(hex(randomblob(2)))||'-4'||substr(lower(hex(randomblob(2))),2)||'-8'||substr(lower(hex(randomblob(2))),2)||'-'||lower(hex(randomblob(6))) AS operation) op
        WHERE h.instance_id=NEW.instance_id;
END;

-- Aggregate cascades have already removed the owner and do not create events.
CREATE TRIGGER IF NOT EXISTS bridge_compat_output_delete
AFTER DELETE ON block_outputs FOR EACH ROW
WHEN EXISTS(SELECT 1 FROM task_instances WHERE id=OLD.instance_id)
 AND NOT EXISTS(SELECT 1 FROM instance_tx_active WHERE instance_id=OLD.instance_id)
BEGIN
    UPDATE task_instances SET mutation_version=mutation_version+1 WHERE id=OLD.instance_id;
    INSERT INTO instance_tx_heads(instance_id,version,sequence) VALUES(OLD.instance_id,(SELECT mutation_version FROM task_instances WHERE id=OLD.instance_id),0)
        ON CONFLICT(instance_id) DO UPDATE SET version=MAX(instance_tx_heads.version,excluded.version);
    UPDATE instance_tx_heads SET sequence=sequence+1 WHERE instance_id=OLD.instance_id;
    INSERT INTO instance_events(tenant_id,instance_id,sequence,operation_id,record)
        SELECT (SELECT tenant_id FROM task_instances WHERE id=OLD.instance_id),OLD.instance_id,h.sequence,op.operation,json_object(
            'tenant_id',(SELECT tenant_id FROM task_instances WHERE id=OLD.instance_id),'instance_id',OLD.instance_id,'sequence',h.sequence,
            'schema_version',1,'operation_id',op.operation,'kind','output_removed',
            'created_at',strftime('%Y-%m-%dT%H:%M:%fZ','now'),'payload',json(json_object('source','storage_compat','block_id',OLD.block_id,'output_id',OLD.id)))
        FROM instance_tx_heads h CROSS JOIN (SELECT lower(hex(randomblob(4)))||'-'||lower(hex(randomblob(2)))||'-4'||substr(lower(hex(randomblob(2))),2)||'-8'||substr(lower(hex(randomblob(2))),2)||'-'||lower(hex(randomblob(6))) AS operation) op
        WHERE h.instance_id=OLD.instance_id;
END;
