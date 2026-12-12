-- Additive deadline projection. Legacy writers require reconciliation until drained.
ALTER TABLE task_instances ADD COLUMN deadline_at TIMESTAMPTZ;
CREATE INDEX idx_task_instances_waiting_deadline
    ON task_instances (deadline_at, id)
    WHERE state = 'waiting' AND deadline_at IS NOT NULL;
CREATE TABLE instance_deadlines (
    instance_id UUID NOT NULL REFERENCES task_instances(id) ON DELETE CASCADE,
    activation_id TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('sla', 'human_input')),
    due_at TIMESTAMPTZ NOT NULL,
    record JSONB NOT NULL,
    PRIMARY KEY (instance_id, activation_id, kind)
);
CREATE INDEX idx_instance_deadlines_due ON instance_deadlines(due_at, instance_id);
CREATE FUNCTION clear_inactive_instance_deadlines() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.state <> 'waiting' THEN
        NEW.deadline_at := NULL;
        DELETE FROM instance_deadlines WHERE instance_id = NEW.id;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER clear_inactive_instance_deadlines
    BEFORE UPDATE OF state ON task_instances FOR EACH ROW
    EXECUTE FUNCTION clear_inactive_instance_deadlines();
