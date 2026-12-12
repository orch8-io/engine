-- Quiesce all writers first. Pending reports need their generation fence and
-- cannot be downgraded; permanently activated databases require backup restore.
DO $$ BEGIN
    IF EXISTS(SELECT 1 FROM engine_release_activation WHERE active) THEN
        RAISE EXCEPTION 'cannot downgrade activated worker accounting ordering';
    END IF;
    IF EXISTS(SELECT 1 FROM worker_report_intents WHERE NOT acked) THEN
        RAISE EXCEPTION 'drain pending worker reports before removing breaker ordering';
    END IF;
END $$;
DROP INDEX idx_worker_report_accounting_order;
DROP INDEX idx_worker_report_continuity_pending;
DROP INDEX idx_worker_report_native_pending;
ALTER TABLE worker_report_intents DROP COLUMN breaker_generation;
DROP TABLE circuit_breaker_order;
