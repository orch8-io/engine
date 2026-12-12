//! Native sqlite implementation of `ExecutionTreeStore`.

use super::SqliteStorage;
use super::helpers::row_to_node;

use super::async_trait;
use chrono::DateTime;
use chrono::Utc;
use orch8_types::error::StorageError;
use orch8_types::execution::ExecutionNode;
use orch8_types::execution::NodeState;
use orch8_types::ids::ExecutionNodeId;
use orch8_types::ids::InstanceId;

#[async_trait]
impl crate::ExecutionTreeStore for SqliteStorage {
    async fn create_execution_node(&self, node: &ExecutionNode) -> Result<(), StorageError> {
        use super::execution_tree::create_node_on;

        let storage = self;

        let mut conn = storage.pool.acquire().await?;
        create_node_on(&mut conn, node).await
    }

    async fn create_execution_nodes_batch(
        &self,
        nodes: &[ExecutionNode],
    ) -> Result<(), StorageError> {
        use super::execution_tree::create_batch_on;

        let storage = self;

        let mut tx = storage.pool.begin().await?;
        create_batch_on(&mut tx, nodes).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn create_execution_nodes_batch_claimed(
        &self,
        instance_id: InstanceId,
        nodes: &[ExecutionNode],
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        use super::claimed_writes::begin;
        use super::claimed_writes::owns_nodes;

        let store = self;

        let Some(mut tx) = begin(store, instance_id, claim_token).await? else {
            return Ok(false);
        };
        let ids: std::collections::HashSet<_> = nodes.iter().map(|node| node.id).collect();
        let parents: Vec<_> = nodes
            .iter()
            .filter_map(|node| node.parent_id)
            .filter(|id| !ids.contains(id))
            .collect();
        if nodes.iter().any(|node| node.instance_id != instance_id)
            || !owns_nodes(&mut tx, instance_id, &parents).await?
        {
            tx.rollback().await?;
            return Ok(false);
        }
        super::execution_tree::create_batch_on(&mut tx, nodes).await?;
        tx.commit().await?;
        Ok(true)
    }
    async fn update_nodes_state_claimed(
        &self,
        instance_id: InstanceId,
        node_ids: &[ExecutionNodeId],
        state: NodeState,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        use super::claimed_writes::begin;
        use super::claimed_writes::owns_nodes;

        let store = self;

        let Some(mut tx) = begin(store, instance_id, claim_token).await? else {
            return Ok(false);
        };
        if !owns_nodes(&mut tx, instance_id, node_ids).await? {
            tx.rollback().await?;
            return Ok(false);
        }
        super::execution_tree::update_nodes_state_on(
            &mut tx,
            node_ids,
            state,
            store.execution_tree_clock.now(),
        )
        .await?;
        tx.commit().await?;
        Ok(true)
    }
    async fn batch_activate_nodes_claimed(
        &self,
        instance_id: InstanceId,
        node_ids: &[ExecutionNodeId],
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        use super::claimed_writes::begin;
        use super::claimed_writes::owns_nodes;

        let store = self;

        let Some(mut tx) = begin(store, instance_id, claim_token).await? else {
            return Ok(false);
        };
        if !owns_nodes(&mut tx, instance_id, node_ids).await? {
            tx.rollback().await?;
            return Ok(false);
        }
        super::execution_tree::batch_activate_nodes_on(
            &mut tx,
            node_ids,
            store.execution_tree_clock.now(),
        )
        .await?;
        tx.commit().await?;
        Ok(true)
    }

    async fn get_execution_tree(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<ExecutionNode>, StorageError> {
        use super::execution_tree::get_tree_on;

        let storage = self;

        let mut conn = storage.pool.acquire().await?;
        get_tree_on(&mut conn, instance_id).await
    }

    async fn get_execution_tree_page(
        &self,
        instance_id: InstanceId,
        after: Option<ExecutionNodeId>,
        limit: u32,
    ) -> Result<Vec<ExecutionNode>, StorageError> {
        let storage = self;

        let query = if after.is_some() {
            "SELECT * FROM execution_tree WHERE instance_id = ?1 AND id > ?3 ORDER BY id LIMIT ?2"
        } else {
            "SELECT * FROM execution_tree WHERE instance_id = ?1 ORDER BY id LIMIT ?2"
        };
        let mut query = sqlx::query(query)
            .bind(instance_id.to_string())
            .bind(i64::from(limit.min(1000)));
        if let Some(after) = after.map(|id| id.to_string()) {
            query = query.bind(after);
        }
        let rows = query.fetch_all(&storage.pool).await?;
        rows.iter().map(row_to_node).collect()
    }

    async fn update_node_state(
        &self,
        node_id: ExecutionNodeId,
        state: NodeState,
    ) -> Result<(), StorageError> {
        use super::execution_tree::update_node_state_on;

        let storage = self;

        let mut conn = storage.pool.acquire().await?;
        update_node_state_on(
            &mut conn,
            node_id,
            state,
            None,
            storage.execution_tree_clock.now(),
        )
        .await?;
        Ok(())
    }
    async fn update_node_state_claimed(
        &self,
        instance_id: InstanceId,
        node_id: ExecutionNodeId,
        state: orch8_types::execution::NodeState,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        use super::claimed_writes::begin;

        let store = self;

        let Some(mut tx) = begin(store, instance_id, claim_token).await? else {
            return Ok(false);
        };
        let changed = super::execution_tree::update_node_state_on(
            &mut tx,
            node_id,
            state,
            Some(instance_id),
            store.execution_tree_clock.now(),
        )
        .await?;
        tx.commit().await?;
        Ok(changed)
    }

    async fn batch_activate_nodes(&self, node_ids: &[ExecutionNodeId]) -> Result<(), StorageError> {
        use super::execution_tree::batch_activate_nodes_on;

        let storage = self;

        if node_ids.is_empty() {
            return Ok(());
        }
        let mut conn = storage.pool.acquire().await?;
        batch_activate_nodes_on(&mut conn, node_ids, storage.execution_tree_clock.now()).await
    }

    async fn update_nodes_state(
        &self,
        node_ids: &[ExecutionNodeId],
        state: NodeState,
    ) -> Result<(), StorageError> {
        use super::execution_tree::update_nodes_state_on;

        let storage = self;

        if node_ids.is_empty() {
            return Ok(());
        }
        let mut conn = storage.pool.acquire().await?;
        update_nodes_state_on(
            &mut conn,
            node_ids,
            state,
            storage.execution_tree_clock.now(),
        )
        .await
    }

    async fn get_children(
        &self,
        parent_id: ExecutionNodeId,
    ) -> Result<Vec<ExecutionNode>, StorageError> {
        let storage = self;

        let rows = sqlx::query(
            "SELECT * FROM execution_tree WHERE parent_id=?1 ORDER BY branch_index, id",
        )
        .bind(parent_id.into_uuid().to_string())
        .fetch_all(&storage.pool)
        .await?;
        rows.iter().map(row_to_node).collect()
    }

    async fn delete_execution_tree(&self, instance_id: InstanceId) -> Result<(), StorageError> {
        use super::execution_tree::delete_tree_on;

        let storage = self;

        let mut conn = storage.pool.acquire().await?;
        delete_tree_on(&mut conn, instance_id).await
    }
}
