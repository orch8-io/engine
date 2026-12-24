-- Rollback for 024_externalized_state_cascade
-- Restore the original FK without ON DELETE CASCADE.
ALTER TABLE externalized_state
    DROP CONSTRAINT IF EXISTS externalized_state_instance_id_fkey;
ALTER TABLE externalized_state
    ADD CONSTRAINT externalized_state_instance_id_fkey
    FOREIGN KEY (instance_id) REFERENCES task_instances(id)
    NOT VALID;
ALTER TABLE externalized_state
    VALIDATE CONSTRAINT externalized_state_instance_id_fkey;
