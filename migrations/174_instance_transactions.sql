-- Additive, opt-in instance transaction log. Legacy audit history is not backfilled.
CREATE TABLE instance_tx_heads (
    instance_id UUID PRIMARY KEY REFERENCES task_instances(id) ON DELETE CASCADE,
    version BIGINT NOT NULL CHECK (version >= 0),
    sequence BIGINT NOT NULL CHECK (sequence >= 0)
);
CREATE TABLE instance_events (
    tenant_id TEXT NOT NULL,
    instance_id UUID NOT NULL,
    sequence BIGINT NOT NULL CHECK (sequence > 0),
    operation_id UUID NOT NULL,
    record JSONB NOT NULL,
    PRIMARY KEY (tenant_id, instance_id, sequence)
);
CREATE TABLE instance_tx_receipts (
    tenant_id TEXT NOT NULL,
    instance_id UUID NOT NULL,
    operation_id UUID NOT NULL,
    fingerprint TEXT NOT NULL,
    result JSONB NOT NULL,
    PRIMARY KEY (tenant_id, instance_id, operation_id)
);

-- Legacy mutations also invalidate Version expectations during the staged rollout.
ALTER TABLE task_instances ADD COLUMN mutation_version BIGINT NOT NULL DEFAULT 0;
CREATE FUNCTION advance_instance_mutation_version() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.mutation_version := OLD.mutation_version + 1;
    RETURN NEW;
END;
$$;
CREATE TRIGGER task_instances_mutation_version BEFORE UPDATE ON task_instances
    FOR EACH ROW EXECUTE FUNCTION advance_instance_mutation_version();
