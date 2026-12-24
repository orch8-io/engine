-- Rollback for 001_create_sequences
DROP INDEX IF EXISTS idx_sequences_unique;
DROP TABLE IF EXISTS sequences CASCADE;
