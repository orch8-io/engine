-- Rollback for 023_externalized_compression
DROP INDEX IF EXISTS idx_externalized_state_instance;
ALTER TABLE externalized_state DROP COLUMN IF EXISTS payload_bytes;
ALTER TABLE externalized_state DROP COLUMN IF EXISTS size_bytes;
ALTER TABLE externalized_state DROP COLUMN IF EXISTS compression;
DO $$ BEGIN
    ALTER TABLE externalized_state ALTER COLUMN payload SET NOT NULL;
EXCEPTION WHEN others THEN NULL;
END $$;
