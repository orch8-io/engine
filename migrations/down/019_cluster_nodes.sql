-- Rollback for 019_cluster_nodes
DROP INDEX IF EXISTS idx_cluster_nodes_status;
DROP TABLE IF EXISTS cluster_nodes CASCADE;
