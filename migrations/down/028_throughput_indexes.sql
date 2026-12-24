-- Rollback for 028_throughput_indexes
DROP INDEX IF EXISTS idx_instances_claim_priority;
