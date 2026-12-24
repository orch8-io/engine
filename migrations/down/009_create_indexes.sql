-- Rollback for 009_create_indexes
DROP INDEX IF EXISTS idx_instances_fire;
DROP INDEX IF EXISTS idx_instances_tenant;
DROP INDEX IF EXISTS idx_instances_sequence;
DROP INDEX IF EXISTS idx_instances_namespace;
DROP INDEX IF EXISTS idx_instances_metadata;
DROP INDEX IF EXISTS idx_exec_tree_instance;
DROP INDEX IF EXISTS idx_exec_tree_parent;
DROP INDEX IF EXISTS idx_block_outputs_instance;
DROP INDEX IF EXISTS idx_signal_inbox_pending;
DROP INDEX IF EXISTS idx_rate_limits_key;
DROP INDEX IF EXISTS idx_externalized_expires;
