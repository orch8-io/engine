-- Rollback is permitted only before permanent activation. Active databases
-- require an offline backup restore; removing the writer fence would be unsafe.
DO $$ BEGIN
    IF EXISTS(SELECT 1 FROM engine_release_activation WHERE active) THEN
        RAISE EXCEPTION 'cannot downgrade an activated writer protocol; restore offline backup';
    END IF;
END $$;
DROP TRIGGER protect_release_activation ON engine_release_activation;
DROP FUNCTION protect_release_activation();
DO $$
DECLARE table_name TEXT;
BEGIN
    FOREACH table_name IN ARRAY ARRAY['task_instances','block_outputs','execution_tree','signal_inbox','worker_tasks','effect_receipts','cluster_nodes'] LOOP
        EXECUTE format('DROP TRIGGER release_writer_fence ON %I',table_name);
    END LOOP;
END $$;
DROP FUNCTION fence_release_writer();
DROP TABLE engine_release_activation;
