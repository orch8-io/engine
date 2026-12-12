-- Guarded downgrade: retained operation receipts require the current writers.
DO $$ BEGIN
    IF EXISTS(SELECT 1 FROM engine_release_activation WHERE active)
       OR EXISTS(SELECT 1 FROM instance_tx_receipts WHERE result->>'phase' IN ('flat_prepare','flat_finish')) THEN
        RAISE EXCEPTION 'cannot downgrade active fused flat-step writers or retained receipts';
    END IF;
END $$;
DROP FUNCTION orch8_finish_flat_step(JSONB);
DROP FUNCTION orch8_prepare_flat_step(JSONB);
DROP FUNCTION append_flat_event(UUID,TEXT,UUID,TEXT,JSONB,BIGINT);
DROP FUNCTION flat_instance_eligible(UUID,TEXT);
DROP FUNCTION flat_instance_lock(UUID,TEXT);
DROP TRIGGER flat_placement_writer ON placement_policies;
DROP FUNCTION lock_flat_placement_writer();
