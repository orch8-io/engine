-- Retained evidence and active writers prohibit lossy downgrade.
DO $$ BEGIN
 IF EXISTS(SELECT 1 FROM engine_release_activation WHERE active) OR EXISTS(SELECT 1 FROM terminal_snapshots) THEN
  RAISE EXCEPTION 'cannot downgrade terminal evidence while writers or retained generations exist';
 END IF;
END $$;
DROP TABLE terminal_snapshot_payloads;
DROP TABLE terminal_snapshot_kv;
DROP TABLE terminal_snapshot_tree;
DROP TABLE terminal_snapshot_outputs;
CREATE OR REPLACE FUNCTION capture_terminal_intents() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.state IN ('completed','failed','cancelled') AND OLD.state <> NEW.state THEN
        INSERT INTO terminal_snapshots(tenant_id,instance_id,transition_version,record)
        VALUES(NEW.tenant_id,NEW.id,OLD.mutation_version+1,jsonb_build_object(
            'parent_run_id',(SELECT context #>> '{runtime,run_id}' FROM task_instances WHERE id=NEW.parent_instance_id),'instance',to_jsonb(NEW),'sequence',(SELECT to_jsonb(s) FROM sequences s WHERE s.id=NEW.sequence_id),
            'tree',COALESCE((SELECT jsonb_agg(to_jsonb(n)) FROM execution_tree n WHERE n.instance_id=NEW.id),'[]'::jsonb),
            'outputs',COALESCE((SELECT jsonb_agg(to_jsonb(o) ORDER BY o.created_at,o.id) FROM block_outputs o WHERE o.instance_id=NEW.id),'[]'::jsonb),
            'kv',COALESCE((SELECT jsonb_object_agg(key,value) FROM instance_kv_state WHERE instance_id=NEW.id AND (expires_at IS NULL OR expires_at>clock_timestamp())),'{}'::jsonb)));
        INSERT INTO terminal_intents(tenant_id,instance_id,transition_version,policy)
        VALUES(NEW.tenant_id,NEW.id,OLD.mutation_version+1,'parent_wake'),
              (NEW.tenant_id,NEW.id,OLD.mutation_version+1,'compensation'),
              (NEW.tenant_id,NEW.id,OLD.mutation_version+1,'cleanup'),
              (NEW.tenant_id,NEW.id,OLD.mutation_version+1,'webhook');
    END IF;
    RETURN NEW;
END;
$$;
-- Frozen payload evidence belongs to the terminal generation, never live reads.
-- Existing snapshots cannot be safely backfilled from mutable reference rows.
CREATE FUNCTION capture_terminal_externalized() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.record := NEW.record || jsonb_build_object('externalized',COALESCE((
        SELECT jsonb_agg(jsonb_build_object('ref_key',e.ref_key,'payload',e.payload,
            'payload_hex',encode(e.payload_bytes,'hex'),'compression',e.compression))
        FROM externalized_state e WHERE e.instance_id=NEW.instance_id
    ),'[]'::jsonb));
    RETURN NEW;
END;
$$;
CREATE TRIGGER capture_terminal_externalized BEFORE INSERT ON terminal_snapshots
FOR EACH ROW EXECUTE FUNCTION capture_terminal_externalized();
