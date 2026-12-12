-- The existing event history is retained. Active protocol databases cannot
-- silently return to writers that omit committed semantic changes.
DO $$ BEGIN
    IF EXISTS(SELECT 1 FROM engine_release_activation WHERE active) THEN
        RAISE EXCEPTION 'cannot remove event bridge after release activation; restore offline backup';
    END IF;
    IF EXISTS(SELECT 1 FROM instance_tx_active) THEN
        RAISE EXCEPTION 'cannot remove event bridge with an active instance transaction';
    END IF;
END $$;
DROP TRIGGER bridge_compat_output_delete ON block_outputs;
DROP FUNCTION bridge_compat_output_delete();
DROP TRIGGER bridge_compat_output_insert ON block_outputs;
DROP FUNCTION bridge_compat_output_insert();
DROP TRIGGER lock_compat_output_parent ON block_outputs;
DROP FUNCTION lock_compat_output_parent();
DROP TRIGGER bridge_compat_instance_snapshot ON task_instances;
DROP FUNCTION bridge_compat_instance_snapshot();
DROP FUNCTION append_compat_instance_event(UUID,TEXT,TEXT,JSONB,BIGINT);
DROP TABLE instance_tx_active;
