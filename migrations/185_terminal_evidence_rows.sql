-- Generation-scoped evidence avoids unbounded JSON aggregation and hex expansion.
CREATE TABLE terminal_snapshot_outputs (
 tenant_id TEXT NOT NULL, instance_id UUID NOT NULL, transition_version BIGINT NOT NULL,
 output_id UUID NOT NULL, block_id TEXT NOT NULL, output_ref TEXT, created_at TIMESTAMPTZ NOT NULL,
 record JSONB NOT NULL, PRIMARY KEY(tenant_id,instance_id,transition_version,output_id),
 FOREIGN KEY(tenant_id,instance_id,transition_version) REFERENCES terminal_snapshots ON DELETE CASCADE
);
CREATE INDEX terminal_snapshot_output_view ON terminal_snapshot_outputs(tenant_id,instance_id,transition_version,block_id,created_at DESC,output_id DESC);
CREATE TABLE terminal_snapshot_tree (
 tenant_id TEXT NOT NULL, instance_id UUID NOT NULL, transition_version BIGINT NOT NULL,
 node_id UUID NOT NULL, record JSONB NOT NULL,
 PRIMARY KEY(tenant_id,instance_id,transition_version,node_id),
 FOREIGN KEY(tenant_id,instance_id,transition_version) REFERENCES terminal_snapshots ON DELETE CASCADE
);
CREATE TABLE terminal_snapshot_kv (
 tenant_id TEXT NOT NULL, instance_id UUID NOT NULL, transition_version BIGINT NOT NULL,
 key TEXT NOT NULL, value JSONB NOT NULL, PRIMARY KEY(tenant_id,instance_id,transition_version,key),
 FOREIGN KEY(tenant_id,instance_id,transition_version) REFERENCES terminal_snapshots ON DELETE CASCADE
);
CREATE TABLE terminal_snapshot_payloads (
 tenant_id TEXT NOT NULL, instance_id UUID NOT NULL, transition_version BIGINT NOT NULL,
 ref_key TEXT NOT NULL, payload JSONB, payload_bytes BYTEA, compression TEXT,
 PRIMARY KEY(tenant_id,instance_id,transition_version,ref_key),
 FOREIGN KEY(tenant_id,instance_id,transition_version) REFERENCES terminal_snapshots ON DELETE CASCADE
);
DROP TRIGGER capture_terminal_externalized ON terminal_snapshots;
DROP FUNCTION capture_terminal_externalized();
CREATE OR REPLACE FUNCTION capture_terminal_intents() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.state IN ('completed','failed','cancelled') AND OLD.state <> NEW.state THEN
  INSERT INTO terminal_snapshots(tenant_id,instance_id,transition_version,record)
  VALUES(NEW.tenant_id,NEW.id,OLD.mutation_version+1,jsonb_build_object(
   'evidence_rows',true,'parent_run_id',(SELECT context #>> '{runtime,run_id}' FROM task_instances WHERE id=NEW.parent_instance_id),
   'instance',to_jsonb(NEW),'sequence',(SELECT to_jsonb(s) FROM sequences s WHERE s.id=NEW.sequence_id),
   'tree','[]'::jsonb,'outputs','[]'::jsonb,'kv','{}'::jsonb));
  INSERT INTO terminal_snapshot_outputs SELECT NEW.tenant_id,NEW.id,OLD.mutation_version+1,o.id,o.block_id,o.output_ref,o.created_at,to_jsonb(o) FROM block_outputs o WHERE o.instance_id=NEW.id;
  INSERT INTO terminal_snapshot_tree SELECT NEW.tenant_id,NEW.id,OLD.mutation_version+1,n.id,to_jsonb(n) FROM execution_tree n WHERE n.instance_id=NEW.id;
  INSERT INTO terminal_snapshot_kv SELECT NEW.tenant_id,NEW.id,OLD.mutation_version+1,key,value FROM instance_kv_state WHERE instance_id=NEW.id AND (expires_at IS NULL OR expires_at>clock_timestamp());
  INSERT INTO terminal_snapshot_payloads SELECT NEW.tenant_id,NEW.id,OLD.mutation_version+1,ref_key,payload,payload_bytes,compression FROM externalized_state WHERE instance_id=NEW.id;
  INSERT INTO terminal_intents(tenant_id,instance_id,transition_version,policy)
  VALUES(NEW.tenant_id,NEW.id,OLD.mutation_version+1,'parent_wake'),(NEW.tenant_id,NEW.id,OLD.mutation_version+1,'compensation'),(NEW.tenant_id,NEW.id,OLD.mutation_version+1,'cleanup'),(NEW.tenant_id,NEW.id,OLD.mutation_version+1,'webhook');
 END IF;
 RETURN NEW;
END;
$$;
