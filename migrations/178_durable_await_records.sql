-- Routing metadata only. Answers remain in encrypted instance/output payloads.
CREATE TABLE instance_awaits (
    id UUID PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    instance_id UUID NOT NULL REFERENCES task_instances(id) ON DELETE CASCADE,
    run_id TEXT NOT NULL,
    block_id TEXT NOT NULL,
    activation_id TEXT NOT NULL,
    generation BIGINT NOT NULL CHECK(generation > 0),
    status TEXT NOT NULL CHECK(status IN ('pending','resolved','timed_out','cancelled')),
    deadline_at TIMESTAMPTZ,
    record JSONB NOT NULL,
    UNIQUE(tenant_id,instance_id,block_id,generation)
);
CREATE UNIQUE INDEX idx_instance_awaits_active ON instance_awaits(tenant_id,instance_id,block_id) WHERE status='pending';
CREATE INDEX idx_instance_awaits_due ON instance_awaits(deadline_at,instance_id) WHERE status='pending' AND deadline_at IS NOT NULL;

-- Legacy writers cannot leave an old run's pending gate active.
CREATE FUNCTION cancel_inactive_instance_awaits() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.state IN ('completed','failed','cancelled')
       OR (NEW.context #>> '{runtime,run_id}') IS DISTINCT FROM (OLD.context #>> '{runtime,run_id}') THEN
        UPDATE instance_awaits
        SET status='cancelled', record=jsonb_set(jsonb_set(record,'{status}','"cancelled"'::jsonb),'{resolved_at}',to_jsonb(clock_timestamp()))
        WHERE instance_id=NEW.id AND status='pending';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER task_instances_cancel_inactive_awaits AFTER UPDATE OF state,context ON task_instances
    FOR EACH ROW EXECUTE FUNCTION cancel_inactive_instance_awaits();
