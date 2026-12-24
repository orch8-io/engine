-- Rollback for 048_queue_routing_rules
DROP INDEX IF EXISTS idx_queue_routing_tenant_handler;
DROP TABLE IF EXISTS queue_routing_rules CASCADE;
