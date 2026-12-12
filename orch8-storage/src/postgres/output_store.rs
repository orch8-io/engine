//! Native postgres implementation of `OutputStore`.

use super::PostgresStorage;
use super::finish_transaction;
use super::rows::BlockOutputRow;

use super::async_trait;
use super::claimed_writes;
use super::outputs;
use chrono::DateTime;
use chrono::Utc;
use orch8_types::error::StorageError;
use orch8_types::ids::BlockId;
use orch8_types::ids::InstanceId;
use orch8_types::ids::TenantId;
use orch8_types::instance::InstanceState;
use orch8_types::output::BlockOutput;
use sqlx::FromRow as _;
use sqlx::Row as _;
use uuid::Uuid;

#[async_trait]
impl crate::OutputStore for PostgresStorage {
    async fn save_block_output(&self, output: &BlockOutput) -> Result<(), StorageError> {
        use super::outputs::save_on;

        let store = self;

        let mut conn = store.pool.acquire().await?;
        save_on(&mut conn, output).await
    }

    async fn save_block_output_claimed(
        &self,
        output: &BlockOutput,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        use super::claimed_writes::begin;

        let store = self;

        let Some(mut tx) = begin(store, output.instance_id, claim_token).await? else {
            return Ok(false);
        };
        super::outputs::save_on(&mut tx, output).await?;
        tx.commit().await?;
        Ok(true)
    }

    async fn get_block_output_claimed(
        &self,
        instance_id: InstanceId,
        tenant: &TenantId,
        block_id: &BlockId,
        claim_token: DateTime<Utc>,
    ) -> Result<crate::ClaimedRead<Option<BlockOutput>>, StorageError> {
        let store = self;

        let row = sqlx::query(
            "SELECT output.* FROM task_instances LEFT JOIN block_outputs output
         ON output.instance_id = task_instances.id AND output.block_id = $3
         WHERE task_instances.id = $1 AND task_instances.tenant_id = $2
         AND task_instances.state = 'running' AND task_instances.claimed_at = $4
         ORDER BY output.created_at DESC, output.id DESC LIMIT 1",
        )
        .bind(instance_id.into_uuid())
        .bind(tenant.as_str())
        .bind(block_id.as_str())
        .bind(claim_token)
        .fetch_optional(&store.pool)
        .await?;
        match row {
            None => Ok(crate::ClaimedRead::Lost),
            Some(row) if row.try_get::<Option<Uuid>, _>("id")?.is_none() => {
                Ok(crate::ClaimedRead::Value(None))
            }
            Some(row) => Ok(crate::ClaimedRead::Value(Some(
                BlockOutputRow::from_row(&row)?.into_output()?,
            ))),
        }
    }

    async fn get_scoped_block_output_attempt(
        &self,
        tenant: &TenantId,
        instance_id: InstanceId,
        block_id: &BlockId,
        attempt: u16,
    ) -> Result<Option<BlockOutput>, StorageError> {
        let store = self;

        let Ok(attempt) = i16::try_from(attempt) else {
            return Ok(None);
        };
        let row = sqlx::query_as::<_, BlockOutputRow>(
            "SELECT o.* FROM block_outputs o JOIN task_instances i ON i.id=o.instance_id
         WHERE i.tenant_id=$1 AND o.instance_id=$2 AND o.block_id=$3 AND o.attempt=$4
           AND o.output_ref IS DISTINCT FROM '__in_progress__'
         ORDER BY o.created_at DESC,o.id DESC LIMIT 1",
        )
        .bind(tenant.as_str())
        .bind(instance_id.into_uuid())
        .bind(block_id.as_str())
        .bind(attempt)
        .fetch_optional(&store.pool)
        .await?;
        row.map(BlockOutputRow::into_output).transpose()
    }

    async fn get_block_output(
        &self,
        instance_id: InstanceId,
        block_id: &BlockId,
    ) -> Result<Option<BlockOutput>, StorageError> {
        let store = self;

        let row = sqlx::query_as::<_, BlockOutputRow>(
        r"SELECT id, instance_id, block_id, output, output_ref, output_size, attempt, created_at, output_encoding
           FROM block_outputs
           WHERE instance_id = $1 AND block_id = $2
           ORDER BY created_at DESC, id DESC
           LIMIT 1",
    )
    .bind(instance_id.into_uuid())
    .bind(block_id.as_str())
    .fetch_optional(&store.pool)
    .await?;
        row.map(BlockOutputRow::into_output).transpose()
    }

    async fn get_block_outputs_batch(
        &self,
        keys: &[(InstanceId, &BlockId)],
    ) -> Result<std::collections::HashMap<(InstanceId, BlockId), BlockOutput>, StorageError> {
        let store = self;

        if keys.is_empty() {
            return Ok(std::collections::HashMap::new());
        }
        let instance_ids: Vec<uuid::Uuid> = keys.iter().map(|(i, _)| i.into_uuid()).collect();
        let block_ids: Vec<&str> = keys.iter().map(|(_, b)| b.as_str()).collect();

        let rows = sqlx::query_as::<_, BlockOutputRow>(
        r"
        WITH pairs(instance_id, block_id) AS (
            SELECT * FROM UNNEST($1::uuid[], $2::text[])
        )
        SELECT DISTINCT ON (b.instance_id, b.block_id)
            b.id, b.instance_id, b.block_id, b.output, b.output_ref, b.output_size, b.attempt, b.created_at, b.output_encoding
        FROM block_outputs b
        JOIN pairs p ON b.instance_id = p.instance_id AND b.block_id = p.block_id
        ORDER BY b.instance_id, b.block_id, b.created_at DESC, b.id DESC
        ",
    )
    .bind(&instance_ids)
    .bind(&block_ids)
    .fetch_all(&store.pool)
    .await?;

        let mut map = std::collections::HashMap::with_capacity(rows.len());
        for row in rows {
            let key = (
                InstanceId::from_uuid(row.instance_id),
                BlockId::new(row.block_id.clone()),
            );
            map.insert(key, row.into_output()?);
        }
        Ok(map)
    }

    async fn get_latest_completed_outputs(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<BlockOutput>, StorageError> {
        let store = self;

        let rows = sqlx::query_as::<_, BlockOutputRow>(crate::current_outputs::POSTGRES_QUERY)
            .bind(instance_id.into_uuid())
            .fetch_all(&store.pool)
            .await?;
        rows.into_iter().map(BlockOutputRow::into_output).collect()
    }

    async fn get_comparison_outputs(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<BlockOutput>, StorageError> {
        let store = self;

        let rows =
            sqlx::query_as::<_, BlockOutputRow>(crate::current_outputs::POSTGRES_COMPARISON_QUERY)
                .bind(instance_id.into_uuid())
                .fetch_all(&store.pool)
                .await?;
        rows.into_iter().map(BlockOutputRow::into_output).collect()
    }

    async fn get_latest_diagnostic_outputs(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<BlockOutput>, StorageError> {
        let store = self;

        let rows =
            sqlx::query_as::<_, BlockOutputRow>(crate::current_outputs::POSTGRES_DIAGNOSTIC_QUERY)
                .bind(instance_id.into_uuid())
                .fetch_all(&store.pool)
                .await?;
        rows.into_iter().map(BlockOutputRow::into_output).collect()
    }

    async fn get_all_outputs(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<BlockOutput>, StorageError> {
        use super::outputs::get_all_on;

        let store = self;

        let mut conn = store.pool.acquire().await?;
        get_all_on(&mut conn, instance_id).await
    }

    async fn get_outputs_after_created_at(
        &self,
        instance_id: InstanceId,
        after: Option<DateTime<Utc>>,
    ) -> Result<Vec<BlockOutput>, StorageError> {
        let store = self;

        let rows = if let Some(after) = after {
            sqlx::query_as::<_, BlockOutputRow>(
            r"SELECT id, instance_id, block_id, output, output_ref, output_size, attempt, created_at, output_encoding
               FROM block_outputs WHERE instance_id = $1 AND created_at >= $2 ORDER BY created_at, id",
        )
        .bind(instance_id.into_uuid())
        .bind(after)
        .fetch_all(&store.pool)
        .await?
        } else {
            sqlx::query_as::<_, BlockOutputRow>(
            r"SELECT id, instance_id, block_id, output, output_ref, output_size, attempt, created_at, output_encoding
               FROM block_outputs WHERE instance_id = $1 ORDER BY created_at, id",
        )
        .bind(instance_id.into_uuid())
        .fetch_all(&store.pool)
        .await?
        };
        rows.into_iter().map(BlockOutputRow::into_output).collect()
    }

    async fn get_completed_block_ids(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<BlockId>, StorageError> {
        let store = self;

        // Exclude internal bookkeeping markers — neither means the block's
        // handler ran to completion:
        //   - `__retry__`: advances the attempt counter after a retryable
        //     failure, but the block must stay eligible for re-execution.
        //   - `__in_progress__`: a crash-mid-step sentinel. The handler's effect
        //     is UNKNOWN (it may not have run at all), so counting the block as
        //     completed would let an instance reach `Completed` without the
        //     step's effect ever happening. Excluding it makes crash recovery
        //     re-execute the step at the same attempt (see `compute_attempt`
        //     and the memoization guard in `execute_step_dry`) — at-least-once,
        //     identical to the tree path.
        let rows: Vec<(String,)> = sqlx::query_as(
        "SELECT DISTINCT block_id FROM block_outputs \
         WHERE instance_id = $1 AND (output_ref IS NULL OR output_ref NOT IN ('__retry__', '__in_progress__'))",
    )
    .bind(instance_id.into_uuid())
    .fetch_all(&store.pool)
    .await?;
        Ok(rows.into_iter().map(|(id,)| BlockId::new(id)).collect())
    }

    async fn get_completed_block_ids_batch(
        &self,
        instance_ids: &[InstanceId],
    ) -> Result<std::collections::HashMap<InstanceId, Vec<BlockId>>, StorageError> {
        let store = self;

        if instance_ids.is_empty() {
            return Ok(std::collections::HashMap::new());
        }
        let uuids: Vec<Uuid> = instance_ids.iter().map(|id| id.into_uuid()).collect();
        // See `get_completed_ids`: internal markers don't count as completed.
        let rows: Vec<(Uuid, String)> = sqlx::query_as(
        "SELECT DISTINCT instance_id, block_id FROM block_outputs \
         WHERE instance_id = ANY($1) AND (output_ref IS NULL OR output_ref NOT IN ('__retry__', '__in_progress__'))",
    )
    .bind(&uuids)
    .fetch_all(&store.pool)
    .await?;

        let mut map: std::collections::HashMap<InstanceId, Vec<BlockId>> =
            std::collections::HashMap::new();
        for (iid, bid) in rows {
            map.entry(InstanceId::from_uuid(iid))
                .or_default()
                .push(BlockId::new(bid));
        }
        Ok(map)
    }

    async fn save_output_and_conditional_transition(
        &self,
        output: &BlockOutput,
        expected_state: InstanceState,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<bool, StorageError> {
        let store = self;

        let applied = crate::instance_tx::output_transition(
            store,
            crate::instance_tx::OutputTransition {
                output,
                expected_state: Some(expected_state),
                state: new_state,
                next_fire_at,
                claim_token: None,
                context: None,
                node_id: None,
            },
        )
        .await?;
        Ok(applied)
    }

    async fn save_output_and_claimed_transition(
        &self,
        output: &BlockOutput,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        let store = self;

        crate::instance_tx::output_transition(
            store,
            crate::instance_tx::OutputTransition {
                output,
                expected_state: Some(orch8_types::instance::InstanceState::Running),
                state: new_state,
                next_fire_at,
                claim_token: Some(claim_token),
                context: None,
                node_id: None,
            },
        )
        .await
    }

    async fn save_output_and_transition(
        &self,
        output: &BlockOutput,
        instance_id: InstanceId,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<(), StorageError> {
        let store = self;

        if output.instance_id != instance_id {
            return Err(StorageError::Constraint("output instance mismatch".into()));
        }
        let applied = crate::instance_tx::output_transition(
            store,
            crate::instance_tx::OutputTransition {
                output,
                expected_state: None,
                state: new_state,
                next_fire_at,
                claim_token: None,
                context: None,
                node_id: None,
            },
        )
        .await?;
        applied
            .then_some(())
            .ok_or_else(|| StorageError::TerminalTarget {
                entity: "instance".into(),
                id: instance_id.to_string(),
            })
    }

    async fn save_output_merge_context_and_transition(
        &self,
        output: &BlockOutput,
        instance_id: InstanceId,
        context: &orch8_types::context::ExecutionContext,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<(), StorageError> {
        let store = self;

        if output.instance_id != instance_id {
            return Err(StorageError::Constraint("output instance mismatch".into()));
        }
        let applied = crate::instance_tx::output_transition(
            store,
            crate::instance_tx::OutputTransition {
                output,
                expected_state: None,
                state: new_state,
                next_fire_at,
                claim_token: None,
                context: Some(context),
                node_id: None,
            },
        )
        .await?;
        applied
            .then_some(())
            .ok_or_else(|| StorageError::TerminalTarget {
                entity: "instance".into(),
                id: instance_id.to_string(),
            })
    }

    async fn save_output_complete_node_and_transition(
        &self,
        output: &BlockOutput,
        node_id: orch8_types::ids::ExecutionNodeId,
        instance_id: InstanceId,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<(), StorageError> {
        let store = self;

        if output.instance_id != instance_id {
            return Err(StorageError::Constraint("output instance mismatch".into()));
        }
        let applied = crate::instance_tx::output_transition(
            store,
            crate::instance_tx::OutputTransition {
                output,
                expected_state: None,
                state: new_state,
                next_fire_at,
                claim_token: None,
                context: None,
                node_id: Some(node_id),
            },
        )
        .await?;
        applied
            .then_some(())
            .ok_or_else(|| StorageError::TerminalTarget {
                entity: "instance".into(),
                id: instance_id.to_string(),
            })
    }

    async fn save_output_complete_node_merge_context_and_transition(
        &self,
        output: &BlockOutput,
        node_id: orch8_types::ids::ExecutionNodeId,
        instance_id: InstanceId,
        context: &orch8_types::context::ExecutionContext,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<(), StorageError> {
        let store = self;

        if output.instance_id != instance_id {
            return Err(StorageError::Constraint("output instance mismatch".into()));
        }
        let applied = crate::instance_tx::output_transition(
            store,
            crate::instance_tx::OutputTransition {
                output,
                expected_state: None,
                state: new_state,
                next_fire_at,
                claim_token: None,
                context: Some(context),
                node_id: Some(node_id),
            },
        )
        .await?;
        applied
            .then_some(())
            .ok_or_else(|| StorageError::TerminalTarget {
                entity: "instance".into(),
                id: instance_id.to_string(),
            })
    }

    async fn delete_block_outputs(
        &self,
        instance_id: InstanceId,
        block_id: &BlockId,
    ) -> Result<u64, StorageError> {
        self.delete_block_outputs_batch(instance_id, std::slice::from_ref(block_id))
            .await
    }

    async fn delete_block_outputs_batch_claimed(
        &self,
        instance_id: InstanceId,
        block_ids: &[BlockId],
        claim_token: DateTime<Utc>,
    ) -> Result<Option<u64>, StorageError> {
        use super::claimed_writes::begin;

        let store = self;
        let id = instance_id;
        let blocks = block_ids;
        let token = claim_token;

        let Some(mut tx) = begin(store, id, token).await? else {
            return Ok(None);
        };
        let count = super::outputs::delete_for_blocks_on(&mut tx, id, blocks).await?;
        tx.commit().await?;
        Ok(Some(count))
    }
    async fn compact_block_outputs(
        &self,
        instance_id: InstanceId,
        block_ids: &[&BlockId],
        retain: u32,
        claim_token: Option<DateTime<Utc>>,
    ) -> Result<Option<u64>, StorageError> {
        if retain == 0 || block_ids.is_empty() {
            return Ok(Some(0));
        }
        if let Some(token) = claim_token {
            let Some(mut tx) = claimed_writes::begin(self, instance_id, token).await? else {
                return Ok(None);
            };
            let deleted = outputs::compact_on(&mut tx, instance_id, block_ids, retain).await?;
            tx.commit().await?;
            Ok(Some(deleted))
        } else {
            let mut tx = self.pool.begin().await?;
            let result = outputs::compact_on(&mut tx, instance_id, block_ids, retain).await;
            finish_transaction(tx, result).await.map(Some)
        }
    }
    async fn delete_block_output_by_id_claimed(
        &self,
        instance_id: InstanceId,
        id: Uuid,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        use super::claimed_writes::begin;

        let store = self;
        let token = claim_token;

        let Some(mut tx) = begin(store, instance_id, token).await? else {
            return Ok(false);
        };
        super::outputs::delete_owned_by_id_on(&mut tx, instance_id, id).await?;
        tx.commit().await?;
        Ok(true)
    }

    async fn delete_block_outputs_batch(
        &self,
        instance_id: InstanceId,
        block_ids: &[BlockId],
    ) -> Result<u64, StorageError> {
        use super::outputs::delete_for_blocks_on;
        let store = self;

        if block_ids.is_empty() {
            return Ok(0);
        }
        let mut tx = store.pool.begin().await?;
        let result = delete_for_blocks_on(&mut tx, instance_id, block_ids).await;
        super::finish_transaction(tx, result).await
    }

    async fn delete_all_block_outputs(&self, instance_id: InstanceId) -> Result<u64, StorageError> {
        use super::outputs::lock_parent_on;

        let store = self;

        let mut tx = store.pool.begin().await?;
        let result = async {
            lock_parent_on(&mut tx, instance_id).await?;
            let deleted = sqlx::query("DELETE FROM block_outputs WHERE instance_id=$1")
                .bind(instance_id.into_uuid())
                .execute(&mut *tx)
                .await?;
            Ok(deleted.rows_affected())
        }
        .await;
        super::finish_transaction(tx, result).await
    }

    async fn delete_sentinel_block_outputs(
        &self,
        instance_id: InstanceId,
    ) -> Result<u64, StorageError> {
        use super::outputs::delete_sentinels_for_instance_on;

        let store = self;

        let mut tx = store.pool.begin().await?;
        let result = delete_sentinels_for_instance_on(&mut tx, instance_id).await;
        super::finish_transaction(tx, result).await
    }

    async fn delete_block_output_by_id(&self, id: Uuid) -> Result<(), StorageError> {
        use super::outputs::delete_owned_by_id_on;

        let store = self;

        let mut tx = store.pool.begin().await?;
        let result = async {
            // Discover ownership without a child-row lock, then take the parent
            // before DELETE. Recheck ownership in the final DELETE predicate.
            let owner: Option<Uuid> =
                sqlx::query_scalar("SELECT instance_id FROM block_outputs WHERE id=$1")
                    .bind(id)
                    .fetch_optional(&mut *tx)
                    .await?;
            if let Some(parent) = owner {
                let instance_id = InstanceId::from_uuid(parent);
                delete_owned_by_id_on(&mut tx, instance_id, id).await?;
            }
            Ok(())
        }
        .await;
        super::finish_transaction(tx, result).await
    }

    async fn get_replay_output_keys(
        &self,
        instance_id: InstanceId,
        max_history_rows: u32,
    ) -> Result<Option<Vec<crate::ReplayOutputKey>>, StorageError> {
        type Row = (Option<Uuid>, Option<String>, Option<String>, i64);

        let storage = self;

        let limit = i64::from(max_history_rows) + 1;
        let rows: Vec<Row> = sqlx::query_as(crate::current_outputs::REPLAY_KEYS_QUERY)
            .bind(instance_id.into_uuid())
            .bind(limit)
            .fetch_all(&storage.pool)
            .await?;
        if rows.first().is_some_and(|row| row.3 >= limit) {
            return Ok(None);
        }
        let mut keys = Vec::with_capacity(rows.len());
        for (id, block, reference, _) in rows {
            let (Some(id), Some(block)) = (id, block) else {
                continue;
            };
            keys.push(crate::ReplayOutputKey {
                id,
                block_id: BlockId::new(block),
                output_ref: reference,
            });
        }
        Ok(Some(keys))
    }

    async fn get_inline_output_by_id(
        &self,
        instance_id: InstanceId,
        id: Uuid,
    ) -> Result<Option<BlockOutput>, StorageError> {
        let storage = self;

        let row = sqlx::query_as::<_, BlockOutputRow>(
            "SELECT * FROM block_outputs WHERE instance_id = $1 AND id = $2
         AND output_ref IS NULL",
        )
        .bind(instance_id.into_uuid())
        .bind(id)
        .fetch_optional(&storage.pool)
        .await?;
        row.map(BlockOutputRow::into_output).transpose()
    }

    async fn get_outputs_page(
        &self,
        instance_id: InstanceId,
        limit: u32,
        offset: u64,
    ) -> Result<Vec<BlockOutput>, StorageError> {
        let store = self;

        let rows = sqlx::query_as::<_, BlockOutputRow>(
        r"SELECT id, instance_id, block_id, output, output_ref, output_size, attempt, created_at, output_encoding
           FROM block_outputs WHERE instance_id = $1
           ORDER BY created_at, id
           LIMIT $2 OFFSET $3",
    )
    .bind(instance_id.into_uuid())
    .bind(i64::from(limit))
    .bind(i64::try_from(offset).unwrap_or(i64::MAX))
    .fetch_all(&store.pool)
    .await?;
        rows.into_iter().map(BlockOutputRow::into_output).collect()
    }

    async fn copy_block_outputs(
        &self,
        src: InstanceId,
        dst: InstanceId,
        block_ids: &[BlockId],
    ) -> Result<u64, StorageError> {
        let store = self;

        if block_ids.is_empty() {
            return Ok(0);
        }
        let ids: Vec<&str> = block_ids.iter().map(orch8_types::BlockId::as_str).collect();
        // Readers order by `(created_at, id)` and treat the last row per block as
        // the winner, relying on UUIDv7 ids being time-ordered. `gen_random_uuid()`
        // (v4) scrambled that tiebreak for same-`created_at` rows in the copy, so
        // mint fresh v7 ids in Rust, in source order (the generator is monotonic
        // within the process), and map old -> new in one INSERT ... SELECT.
        let mut tx = store.pool.begin().await?;
        let src_ids: Vec<uuid::Uuid> = sqlx::query_scalar(
            r"SELECT id FROM block_outputs
          WHERE instance_id = $1 AND block_id = ANY($2) AND output_ref IS NULL
          ORDER BY created_at, id",
        )
        .bind(src.into_uuid())
        .bind(&ids)
        .fetch_all(&mut *tx)
        .await?;
        if src_ids.is_empty() {
            return Ok(0);
        }
        let new_ids: Vec<uuid::Uuid> = src_ids.iter().map(|_| uuid::Uuid::now_v7()).collect();
        let result = sqlx::query(
        r"
        INSERT INTO block_outputs (id, instance_id, block_id, output, output_ref, output_size, attempt, created_at, output_encoding)
        SELECT m.new_id, $2, b.block_id, b.output, b.output_ref, b.output_size, b.attempt, b.created_at, b.output_encoding
        FROM UNNEST($3::uuid[], $4::uuid[]) AS m(old_id, new_id)
        JOIN block_outputs b ON b.instance_id = $1 AND b.id = m.old_id
        ",
    )
    .bind(src.into_uuid())
    .bind(dst.into_uuid())
    .bind(&src_ids)
    .bind(&new_ids)
    .execute(&mut *tx)
    .await?;
        tx.commit().await?;
        Ok(result.rows_affected())
    }
}
