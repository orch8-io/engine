-- Rollback for 013_resource_pools_v2
DROP INDEX IF EXISTS idx_pool_resources_resource_key;
DROP INDEX IF EXISTS idx_pool_resources_pool_id;
DROP TABLE IF EXISTS pool_resources CASCADE;
ALTER TABLE resource_pools DROP COLUMN IF EXISTS updated_at;
ALTER TABLE resource_pools DROP COLUMN IF EXISTS created_at;
ALTER TABLE resource_pools DROP COLUMN IF EXISTS round_robin_index;
ALTER TABLE resource_pools DROP COLUMN IF EXISTS strategy;
