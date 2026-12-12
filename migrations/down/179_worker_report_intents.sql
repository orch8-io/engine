-- Remove durable worker-report application receipts only before activation and
-- only when no accepted report evidence remains. Never discard replay history.
DO $$ BEGIN
    IF to_regclass('engine_release_activation') IS NOT NULL THEN
        IF EXISTS (SELECT 1 FROM engine_release_activation WHERE active) THEN
            RAISE EXCEPTION 'cannot remove worker-report receipts while the release writer protocol is active';
        END IF;
    END IF;
    IF EXISTS (SELECT 1 FROM worker_report_intents) THEN
        RAISE EXCEPTION 'archive worker-report receipts before removing durable report delivery';
    END IF;
END $$;
DROP TABLE worker_report_intents;
