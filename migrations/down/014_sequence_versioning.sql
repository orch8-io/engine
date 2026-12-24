-- Rollback for 014_sequence_versioning
ALTER TABLE sequences DROP COLUMN IF EXISTS deprecated;
