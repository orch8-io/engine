DROP TRIGGER IF EXISTS capture_terminal_intents;
CREATE TRIGGER capture_terminal_intents
AFTER UPDATE OF state ON task_instances FOR EACH ROW
WHEN NEW.state IN ('completed','failed','cancelled') AND OLD.state <> NEW.state
BEGIN
    INSERT INTO terminal_snapshots(tenant_id,instance_id,transition_version,record)
        VALUES(NEW.tenant_id,NEW.id,OLD.mutation_version+1,json_object('evidence_rows',json('true'),'parent_run_id',(SELECT json_extract(context,'$.runtime.run_id') FROM task_instances WHERE id=NEW.parent_instance_id),'instance',json_object('id',NEW.id,'sequence_id',NEW.sequence_id,'tenant_id',NEW.tenant_id,'namespace',NEW.namespace,'state',NEW.state,'next_fire_at',NEW.next_fire_at,'priority',NEW.priority,'timezone',NEW.timezone,'metadata',json(NEW.metadata),'context',json(NEW.context),'concurrency_key',NEW.concurrency_key,'max_concurrency',NEW.max_concurrency,'idempotency_key',NEW.idempotency_key,'session_id',NEW.session_id,'parent_instance_id',NEW.parent_instance_id,'budget',json(NEW.budget),'created_at',NEW.created_at,'updated_at',NEW.updated_at,'sub_tenant',NEW.sub_tenant),'sequence',json((SELECT json_object('id',s.id,'tenant_id',s.tenant_id,'namespace',s.namespace,'name',s.name,'version',s.version,'deprecated',json(CASE WHEN s.deprecated THEN 'true' ELSE 'false' END),'status',s.status,'blocks',json(s.blocks),'interceptors',json(s.interceptors),'input_schema',json(s.input_schema),'sla',json(s.sla),'on_failure',json(s.on_failure),'on_cancel',json(s.on_cancel),'placement',json(s.placement),'created_at',s.created_at,'sub_tenant',s.sub_tenant,'embed',json(s.embed)) FROM sequences s WHERE s.id=NEW.sequence_id)),'tree',json('[]'),'outputs',json('[]'),'kv',json('{}')));
    INSERT INTO terminal_snapshot_outputs SELECT NEW.tenant_id,NEW.id,OLD.mutation_version+1,o.id,o.block_id,o.output_ref,o.created_at,json_object('id',o.id,'instance_id',o.instance_id,'block_id',o.block_id,'output',json(o.output),'output_ref',o.output_ref,'output_size',o.output_size,'attempt',o.attempt,'created_at',o.created_at) FROM block_outputs o WHERE o.instance_id=NEW.id;
    INSERT INTO terminal_snapshot_tree SELECT NEW.tenant_id,NEW.id,OLD.mutation_version+1,n.id,json_object('id',n.id,'instance_id',n.instance_id,'block_id',n.block_id,'parent_id',n.parent_id,'block_type',n.block_type,'branch_index',n.branch_index,'state',n.state,'started_at',n.started_at,'completed_at',n.completed_at) FROM execution_tree n WHERE n.instance_id=NEW.id;
    INSERT INTO terminal_snapshot_kv SELECT NEW.tenant_id,NEW.id,OLD.mutation_version+1,key,value FROM instance_kv_state WHERE instance_id=NEW.id AND (expires_at IS NULL OR julianday(expires_at)>julianday('now'));
    INSERT INTO terminal_snapshot_payloads SELECT NEW.tenant_id,NEW.id,OLD.mutation_version+1,ref_key,payload,payload_bytes,compression FROM externalized_state WHERE instance_id=NEW.id;
    INSERT INTO terminal_intents(tenant_id,instance_id,transition_version,policy)
        VALUES(NEW.tenant_id,NEW.id,OLD.mutation_version+1,'parent_wake'),
              (NEW.tenant_id,NEW.id,OLD.mutation_version+1,'compensation'),
              (NEW.tenant_id,NEW.id,OLD.mutation_version+1,'cleanup'),
              (NEW.tenant_id,NEW.id,OLD.mutation_version+1,'webhook');
END;
-- Pending policies never block resume. Only an actively dispatched bounded
-- callback retains a fence until its receipt settles or its lease expires.
CREATE TRIGGER IF NOT EXISTS terminal_active_dispatch_fence
BEFORE UPDATE OF state,context ON task_instances FOR EACH ROW
WHEN (NEW.state IS NOT OLD.state OR json_extract(NEW.context,'$.runtime.run_id') IS NOT json_extract(OLD.context,'$.runtime.run_id'))
 AND EXISTS (SELECT 1 FROM terminal_intents i JOIN terminal_dispatches d
    USING(tenant_id,instance_id,transition_version,policy)
    WHERE i.instance_id=OLD.id AND i.status='claimed' AND d.status='started'
      AND julianday(i.lease_until)>julianday('now'))
BEGIN
    SELECT RAISE(ABORT,'terminal callback is active; retry resume after its bounded lease');
END;
CREATE TRIGGER IF NOT EXISTS terminal_active_delete_fence
BEFORE DELETE ON task_instances FOR EACH ROW
WHEN EXISTS (SELECT 1 FROM terminal_intents i JOIN terminal_dispatches d
    USING(tenant_id,instance_id,transition_version,policy)
    WHERE i.instance_id=OLD.id AND i.status='claimed' AND d.status='started'
      AND julianday(i.lease_until)>julianday('now'))
BEGIN
    SELECT RAISE(ABORT,'terminal callback is active; retry deletion after its bounded lease');
END;
