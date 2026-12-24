#![allow(clippy::wildcard_imports)]
use super::*;

#[async_trait]
pub trait ExecutionTreeStore: Send + Sync + 'static {
    async fn create_execution_node(&self, node: &ExecutionNode) -> Result<(), StorageError>;

    async fn create_execution_nodes_batch(
        &self,
        nodes: &[ExecutionNode],
    ) -> Result<(), StorageError>;

    /// Create nodes only while this exact running claim owns the instance.
    /// Nodes naming another instance or parents outside this instance return
    /// false without writing any row. Existing identities remain constraint errors.
    async fn create_execution_nodes_batch_claimed(
        &self,
        instance_id: InstanceId,
        nodes: &[ExecutionNode],
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    /// Transition one owned batch atomically with the claim check. Missing or
    /// foreign node ids return false without changing any node or timestamp.
    async fn update_nodes_state_claimed(
        &self,
        instance_id: InstanceId,
        node_ids: &[ExecutionNodeId],
        state: NodeState,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    /// Activate pending owned nodes atomically with the claim check. Already
    /// running nodes remain unchanged; a lost claim or foreign id returns false.
    async fn batch_activate_nodes_claimed(
        &self,
        instance_id: InstanceId,
        node_ids: &[ExecutionNodeId],
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    async fn get_execution_tree(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<ExecutionNode>, StorageError>;

    /// Enumerate a bounded page of execution nodes in immutable ID order.
    async fn get_execution_tree_page(
        &self,
        instance_id: InstanceId,
        after: Option<ExecutionNodeId>,
        limit: u32,
    ) -> Result<Vec<ExecutionNode>, StorageError> {
        let _ = (instance_id, after, limit);
        Err(StorageError::Unsupported(
            "execution tree pagination".into(),
        ))
    }

    async fn update_node_state(
        &self,
        node_id: ExecutionNodeId,
        state: NodeState,
    ) -> Result<(), StorageError>;

    /// Change a node only while its instance is Running under this claim.
    /// Serializes with instance recovery; a lost claim or mismatched node
    /// returns false without changing the node or its timestamps.
    async fn update_node_state_claimed(
        &self,
        instance_id: InstanceId,
        node_id: ExecutionNodeId,
        state: orch8_types::execution::NodeState,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    /// Batch-activate multiple nodes from Pending to Running in a single
    /// round-trip. Only nodes that are currently Pending are updated.
    async fn batch_activate_nodes(&self, node_ids: &[ExecutionNodeId]) -> Result<(), StorageError>;

    /// Batch transition a set of nodes to the same target state in a single
    /// round-trip. Timestamps (`started_at` / `completed_at`) are updated
    /// using the same rules as [`Self::update_node_state`].
    ///
    /// Callers: iteration-boundary reset loops in `Loop` / `ForEach` that
    /// previously issued one UPDATE per descendant. For a moderately nested
    /// subtree this cuts N round-trips to 1.
    async fn update_nodes_state(
        &self,
        node_ids: &[ExecutionNodeId],
        state: NodeState,
    ) -> Result<(), StorageError>;

    async fn get_children(
        &self,
        parent_id: ExecutionNodeId,
    ) -> Result<Vec<ExecutionNode>, StorageError>;

    /// Delete all execution tree nodes for an instance (used by retry to
    /// force the evaluator to rebuild the tree from scratch).
    async fn delete_execution_tree(&self, instance_id: InstanceId) -> Result<(), StorageError>;
}

// ============================================================================
// Sub-trait 4: OutputStore
// ============================================================================

/// Metadata for a selected replay output, without its stored payload.
pub struct ReplayOutputKey {
    pub id: Uuid,
    pub block_id: BlockId,
    pub output_ref: Option<String>,
}
