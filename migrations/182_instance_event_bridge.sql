-- Record new semantic writes from compatibility adapters. No history backfill.
-- Explicit InstanceTx commands own their typed events and suppress this bridge
-- using a marker inserted/deleted inside their existing SQL transaction.
CREATE TABLE instance_tx_active (
    instance_id UUID PRIMARY KEY REFERENCES task_instances(id) ON DELETE CASCADE
);

CREATE FUNCTION append_compat_instance_event(
    target UUID, tenant TEXT, event_kind TEXT, event_payload JSONB, snapshot_version BIGINT
) RETURNS void LANGUAGE plpgsql AS $$
DECLARE event_sequence BIGINT;
DECLARE operation UUID := gen_random_uuid();
DECLARE event_time TIMESTAMPTZ := clock_timestamp();
BEGIN
    -- Parent-first serialization is shared by state UPDATE and output INSERT.
    PERFORM 1 FROM task_instances WHERE id=target FOR UPDATE;
    INSERT INTO instance_tx_heads(instance_id,version,sequence)
        VALUES(target,snapshot_version,1)
        ON CONFLICT(instance_id) DO UPDATE SET
            version=GREATEST(instance_tx_heads.version,EXCLUDED.version),
            sequence=instance_tx_heads.sequence+1
        RETURNING sequence INTO event_sequence;
    INSERT INTO instance_events(tenant_id,instance_id,sequence,operation_id,record)
        VALUES(tenant,target,event_sequence,operation,jsonb_build_object(
            'tenant_id',tenant,'instance_id',target,'sequence',event_sequence,
            'schema_version',1,'operation_id',operation,'kind',event_kind,
            'created_at',event_time,'payload',event_payload));
END;
$$;

CREATE FUNCTION bridge_compat_instance_snapshot() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS(SELECT 1 FROM instance_tx_active WHERE instance_id=NEW.id) THEN RETURN NEW; END IF;
    IF NEW.state IS DISTINCT FROM OLD.state OR NEW.next_fire_at IS DISTINCT FROM OLD.next_fire_at THEN
        PERFORM append_compat_instance_event(NEW.id,NEW.tenant_id,'state_changed',
            jsonb_build_object('source','storage_compat','from',OLD.state,'to',NEW.state,
                               'next_fire_changed',NEW.next_fire_at IS DISTINCT FROM OLD.next_fire_at),NEW.mutation_version);
    END IF;
    IF NEW.context IS DISTINCT FROM OLD.context THEN
        PERFORM append_compat_instance_event(NEW.id,NEW.tenant_id,'context_changed',
            jsonb_build_object('source','storage_compat'),NEW.mutation_version);
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER bridge_compat_instance_snapshot AFTER UPDATE OF state,next_fire_at,context ON task_instances
    FOR EACH ROW EXECUTE FUNCTION bridge_compat_instance_snapshot();

CREATE FUNCTION lock_compat_output_parent() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    -- BEFORE INSERT runs before the FK takes a parent KEY SHARE lock. Locking
    -- here avoids a later FK-lock upgrade against an InstanceTx parent writer.
    PERFORM 1 FROM task_instances WHERE id=NEW.instance_id FOR UPDATE;
    RETURN NEW;
END;
$$;
CREATE TRIGGER lock_compat_output_parent BEFORE INSERT ON block_outputs
    FOR EACH ROW EXECUTE FUNCTION lock_compat_output_parent();

CREATE FUNCTION bridge_compat_output_insert() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE owner TEXT;
DECLARE snapshot_version BIGINT;
BEGIN
    IF EXISTS(SELECT 1 FROM instance_tx_active WHERE instance_id=NEW.instance_id) THEN RETURN NEW; END IF;
    UPDATE task_instances SET mutation_version=mutation_version+1 WHERE id=NEW.instance_id
        RETURNING tenant_id,mutation_version INTO owner,snapshot_version;
    IF NOT FOUND THEN RAISE EXCEPTION 'output parent does not exist'; END IF;
    PERFORM append_compat_instance_event(NEW.instance_id,owner,'output_saved',
        jsonb_build_object('source','storage_compat','block_id',NEW.block_id,'output_id',NEW.id),snapshot_version);
    RETURN NEW;
END;
$$;
CREATE TRIGGER bridge_compat_output_insert AFTER INSERT ON block_outputs
    FOR EACH ROW EXECUTE FUNCTION bridge_compat_output_insert();

-- Existing-row DELETE writers lock their parent transactionally before they
-- lock output rows. Aggregate purges suppress these retention-only removals.
CREATE FUNCTION bridge_compat_output_delete() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE owner TEXT;
DECLARE snapshot_version BIGINT;
BEGIN
    IF EXISTS(SELECT 1 FROM instance_tx_active WHERE instance_id=OLD.instance_id)
       OR NOT EXISTS(SELECT 1 FROM task_instances WHERE id=OLD.instance_id) THEN RETURN OLD; END IF;
    UPDATE task_instances SET mutation_version=mutation_version+1 WHERE id=OLD.instance_id
        RETURNING tenant_id,mutation_version INTO owner,snapshot_version;
    IF NOT FOUND THEN RETURN OLD; END IF;
    PERFORM append_compat_instance_event(OLD.instance_id,owner,'output_removed',
        jsonb_build_object('source','storage_compat','block_id',OLD.block_id,'output_id',OLD.id),snapshot_version);
    RETURN OLD;
END;
$$;
CREATE TRIGGER bridge_compat_output_delete AFTER DELETE ON block_outputs
    FOR EACH ROW EXECUTE FUNCTION bridge_compat_output_delete();
