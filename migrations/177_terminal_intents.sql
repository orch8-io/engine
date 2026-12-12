-- Frozen terminal generation and leased policy delivery. Stored encrypted fields remain encrypted.
CREATE TABLE terminal_snapshots (
    tenant_id TEXT NOT NULL, instance_id UUID NOT NULL, transition_version BIGINT NOT NULL,
    record JSONB NOT NULL, PRIMARY KEY(tenant_id,instance_id,transition_version)
);
CREATE TABLE terminal_intents (
    tenant_id TEXT NOT NULL, instance_id UUID NOT NULL, transition_version BIGINT NOT NULL,
    policy TEXT NOT NULL CHECK(policy IN ('parent_wake','compensation','cleanup','webhook')),
    status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','claimed','done','ambiguous')),
    claim_token UUID, lease_until TIMESTAMPTZ,
    PRIMARY KEY(tenant_id,instance_id,transition_version,policy),
    FOREIGN KEY(tenant_id,instance_id,transition_version) REFERENCES terminal_snapshots(tenant_id,instance_id,transition_version)
);
CREATE INDEX idx_terminal_intents_pending ON terminal_intents(status,lease_until);
CREATE TABLE terminal_dispatches (
    tenant_id TEXT NOT NULL, instance_id UUID NOT NULL, transition_version BIGINT NOT NULL,
    policy TEXT NOT NULL, step_key TEXT NOT NULL, status TEXT NOT NULL CHECK(status IN ('started','done','ambiguous')),
    PRIMARY KEY(tenant_id,instance_id,transition_version,policy,step_key)
);
CREATE FUNCTION capture_terminal_intents() RETURNS trigger LANGUAGE plpgsql AS $$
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
CREATE TRIGGER capture_terminal_intents AFTER UPDATE OF state ON task_instances
    FOR EACH ROW EXECUTE FUNCTION capture_terminal_intents();

CREATE FUNCTION fence_active_terminal_dispatch() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS(SELECT 1 FROM terminal_intents i JOIN terminal_dispatches d
        USING(tenant_id,instance_id,transition_version,policy)
        WHERE i.instance_id=OLD.id AND i.status='claimed' AND d.status='started'
          AND i.lease_until>clock_timestamp()) THEN
        IF TG_OP='DELETE' THEN
            RAISE EXCEPTION 'terminal callback is active; retry deletion after its bounded lease';
        ELSIF NEW.state IS DISTINCT FROM OLD.state OR NEW.context #>> '{runtime,run_id}' IS DISTINCT FROM OLD.context #>> '{runtime,run_id}' THEN
            RAISE EXCEPTION 'terminal callback is active; retry resume after its bounded lease';
        END IF;
    END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER terminal_active_dispatch_fence BEFORE UPDATE OF state,context ON task_instances
    FOR EACH ROW EXECUTE FUNCTION fence_active_terminal_dispatch();
CREATE TRIGGER terminal_active_delete_fence BEFORE DELETE ON task_instances
    FOR EACH ROW EXECUTE FUNCTION fence_active_terminal_dispatch();
