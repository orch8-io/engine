//! Native sqlite implementation of `OutputStore`.

use super::SqliteStorage;
use super::finish_transaction;
use super::helpers::row_to_output;
use super::helpers::ts;

use super::Uuid;
use super::async_trait;
use super::claimed_writes;
use super::helpers;
use super::outputs;
use chrono::DateTime;
use chrono::Utc;

use orch8_types::error::StorageError;
use orch8_types::ids::BlockId;

use orch8_types::ids::InstanceId;
use orch8_types::ids::TenantId;
use orch8_types::instance::InstanceState;
use orch8_types::output::BlockOutput;
use sqlx::Row;
use std::collections::HashMap;

#[async_trait]
impl crate::OutputStore for SqliteStorage {
    async fn save_block_output(&self, output: &BlockOutput) -> Result<(), StorageError> {
        use super::outputs::save_on;

        let storage = self;

        let mut conn = storage.pool.acquire().await?;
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
        let storage = self;

        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT output.* FROM task_instances LEFT JOIN block_outputs output
         ON output.instance_id = task_instances.id AND output.block_id = ?3
         WHERE task_instances.id = ?1 AND task_instances.tenant_id = ?2
         AND task_instances.state = 'running' AND task_instances.claimed_at = ?4 AND {}
         ORDER BY output.created_at DESC, output.id DESC LIMIT 1",
            super::mobile_execution::ALLOWED
        )))
        .bind(instance_id.to_string())
        .bind(tenant.as_str())
        .bind(block_id.as_str())
        .bind(ts(claim_token))
        .fetch_optional(&storage.pool)
        .await?;
        match row {
            None => Ok(crate::ClaimedRead::Lost),
            Some(row) if row.try_get::<Option<String>, _>("id")?.is_none() => {
                Ok(crate::ClaimedRead::Value(None))
            }
            Some(row) => Ok(crate::ClaimedRead::Value(Some(row_to_output(&row)?))),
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

        let row = sqlx::query(
            "SELECT o.* FROM block_outputs o JOIN task_instances i ON i.id=o.instance_id
         WHERE i.tenant_id=?1 AND o.instance_id=?2 AND o.block_id=?3 AND o.attempt=?4
           AND o.output_ref IS NOT '__in_progress__'
         ORDER BY o.created_at DESC,o.id DESC LIMIT 1",
        )
        .bind(tenant.as_str())
        .bind(instance_id.to_string())
        .bind(block_id.as_str())
        .bind(i64::from(attempt))
        .fetch_optional(&store.pool)
        .await?;
        row.as_ref().map(row_to_output).transpose()
    }

    async fn get_block_output(
        &self,
        instance_id: InstanceId,
        block_id: &BlockId,
    ) -> Result<Option<BlockOutput>, StorageError> {
        let storage = self;

        // `id DESC` tiebreaker: `copy_block_outputs` (fork-from) preserves
        // `created_at` verbatim, so several rows can share one timestamp; without
        // the second key the "latest" row is planner-dependent. UUIDv7 ids order
        // lexicographically by insertion — same convention as `get_all`.
        let row = sqlx::query("SELECT * FROM block_outputs WHERE instance_id=?1 AND block_id=?2 ORDER BY created_at DESC, id DESC LIMIT 1")
        .bind(instance_id.into_uuid().to_string()).bind(block_id.as_str())
        .fetch_optional(&storage.pool).await?;
        row.as_ref().map(row_to_output).transpose()
    }

    async fn get_block_outputs_batch(
        &self,
        keys: &[(InstanceId, &BlockId)],
    ) -> Result<std::collections::HashMap<(InstanceId, BlockId), BlockOutput>, StorageError> {
        use super::outputs::GET_BATCH_CHUNK_SIZE;

        let storage = self;

        if keys.is_empty() {
            return Ok(std::collections::HashMap::new());
        }

        // SQLite has a default limit of 999 host parameters per query. Each key
        // uses 2 binds, so chunk at 400 to stay well under the limit and avoid
        // planner overhead from enormous OR chains.
        let mut map = std::collections::HashMap::with_capacity(keys.len());

        for chunk in keys.chunks(GET_BATCH_CHUNK_SIZE) {
            let mut qb = sqlx::QueryBuilder::new("SELECT * FROM block_outputs WHERE ");
            for (i, (inst_id, block_id)) in chunk.iter().enumerate() {
                if i > 0 {
                    qb.push(" OR ");
                }
                qb.push("(instance_id=");
                qb.push_bind(inst_id.into_uuid().to_string());
                qb.push(" AND block_id=");
                qb.push_bind(block_id.as_str());
                qb.push(")");
            }
            qb.push(" ORDER BY instance_id, block_id, created_at DESC, id DESC");

            let rows = qb.build().fetch_all(&storage.pool).await?;
            for row in rows {
                let out = row_to_output(&row)?;
                let key = (out.instance_id, out.block_id.clone());
                // Because we order by created_at DESC, the first row for each key is the most recent.
                map.entry(key).or_insert(out);
            }
        }

        Ok(map)
    }

    async fn get_latest_completed_outputs(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<BlockOutput>, StorageError> {
        let storage = self;

        let rows = sqlx::query(crate::current_outputs::SQLITE_QUERY)
            .bind(instance_id.to_string())
            .fetch_all(&storage.pool)
            .await?;
        rows.iter().map(row_to_output).collect()
    }

    async fn get_comparison_outputs(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<BlockOutput>, StorageError> {
        let store = self;

        let rows = sqlx::query(crate::current_outputs::SQLITE_COMPARISON_QUERY)
            .bind(instance_id.to_string())
            .fetch_all(&store.pool)
            .await?;
        rows.iter().map(row_to_output).collect()
    }

    async fn get_latest_diagnostic_outputs(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<BlockOutput>, StorageError> {
        let storage = self;

        let rows = sqlx::query(crate::current_outputs::SQLITE_DIAGNOSTIC_QUERY)
            .bind(instance_id.to_string())
            .fetch_all(&storage.pool)
            .await?;
        rows.iter().map(row_to_output).collect()
    }

    async fn get_all_outputs(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<BlockOutput>, StorageError> {
        use super::outputs::get_all_on;

        let storage = self;

        let mut conn = storage.pool.acquire().await?;
        get_all_on(&mut conn, instance_id).await
    }

    async fn get_outputs_after_created_at(
        &self,
        instance_id: InstanceId,
        after: Option<DateTime<Utc>>,
    ) -> Result<Vec<BlockOutput>, StorageError> {
        let storage = self;

        let rows = if let Some(after) = after {
            sqlx::query(
            // Inclusive bound — see StorageBackend::get_outputs_after_created_at.
            "SELECT * FROM block_outputs WHERE instance_id=?1 AND created_at >= ?2 ORDER BY created_at, id"
        )
        .bind(instance_id.into_uuid().to_string())
        .bind(ts(after))
        .fetch_all(&storage.pool)
        .await?
        } else {
            sqlx::query("SELECT * FROM block_outputs WHERE instance_id=?1 ORDER BY created_at, id")
                .bind(instance_id.into_uuid().to_string())
                .fetch_all(&storage.pool)
                .await?
        };
        rows.iter().map(row_to_output).collect()
    }

    async fn get_completed_block_ids(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<BlockId>, StorageError> {
        let storage = self;

        // Exclude internal bookkeeping markers — neither means the block's
        // handler ran to completion:
        //   - `__retry__`: advances the attempt counter (via `get_block_output`)
        //     after a retryable failure, but the block must stay eligible for
        //     re-execution.
        //   - `__in_progress__`: a crash-mid-step sentinel. The handler's effect
        //     is UNKNOWN (it may not have run at all), so counting the block as
        //     completed would let an instance reach `Completed` without the
        //     step's effect ever happening — and `build_outputs_shape` would feed
        //     the sentinel JSON to downstream `{{ outputs.* }}` templates.
        //     Excluding it makes crash recovery re-execute the step at the same
        //     attempt (see `compute_attempt` and the memoization guard in
        //     `execute_step_dry`) — at-least-once, identical to the tree path.
        let rows = sqlx::query(
        "SELECT DISTINCT block_id FROM block_outputs \
         WHERE instance_id=?1 AND (output_ref IS NULL OR output_ref NOT IN ('__retry__', '__in_progress__'))",
    )
    .bind(instance_id.into_uuid().to_string())
    .fetch_all(&storage.pool)
    .await?;
        Ok(rows
            .iter()
            .map(|r| BlockId::new(r.get::<String, _>("block_id")))
            .collect())
    }

    async fn get_completed_block_ids_batch(
        &self,
        instance_ids: &[InstanceId],
    ) -> Result<std::collections::HashMap<InstanceId, Vec<BlockId>>, StorageError> {
        let storage = self;

        if instance_ids.is_empty() {
            return Ok(HashMap::new());
        }
        let mut qb = sqlx::QueryBuilder::new(
            "SELECT DISTINCT instance_id, block_id FROM block_outputs WHERE instance_id IN (",
        );
        let mut separated = qb.separated(",");
        for id in instance_ids {
            separated.push_bind(id.to_string());
        }
        // See `get_completed_ids`: internal markers don't count as completed.
        separated.push_unseparated(
            ") AND (output_ref IS NULL OR output_ref NOT IN ('__retry__', '__in_progress__'))",
        );
        let query = qb.build();
        let rows = query.fetch_all(&storage.pool).await?;
        let mut result: HashMap<InstanceId, Vec<BlockId>> =
            instance_ids.iter().map(|id| (*id, Vec::new())).collect();
        for row in &rows {
            let iid_str: String = row.get("instance_id");
            let block_id = BlockId::new(row.get::<String, _>("block_id"));
            if let Ok(uuid) = iid_str.parse::<uuid::Uuid>() {
                let iid = InstanceId::from_uuid(uuid);
                result.entry(iid).or_default().push(block_id);
            }
        }
        Ok(result)
    }

    async fn save_output_and_conditional_transition(
        &self,
        output: &BlockOutput,
        expected_state: InstanceState,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<bool, StorageError> {
        let storage = self;

        let applied = crate::instance_tx::output_transition(
            storage,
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
        let storage = self;

        if output.instance_id != instance_id {
            return Err(StorageError::Constraint("output instance mismatch".into()));
        }
        let applied = crate::instance_tx::output_transition(
            storage,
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
        let storage = self;

        if output.instance_id != instance_id {
            return Err(StorageError::Constraint("output instance mismatch".into()));
        }
        let applied = crate::instance_tx::output_transition(
            storage,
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
        let storage = self;

        if output.instance_id != instance_id {
            return Err(StorageError::Constraint("output instance mismatch".into()));
        }
        let applied = crate::instance_tx::output_transition(
            storage,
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
        let storage = self;

        if output.instance_id != instance_id {
            return Err(StorageError::Constraint("output instance mismatch".into()));
        }
        let applied = crate::instance_tx::output_transition(
            storage,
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
            let mut tx = helpers::begin_immediate(&self.pool).await?;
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
        let storage = self;

        if block_ids.is_empty() {
            return Ok(0);
        }
        let mut tx = super::helpers::begin_immediate(&storage.pool).await?;
        let result = delete_for_blocks_on(&mut tx, instance_id, block_ids).await;
        super::finish_transaction(tx, result).await
    }

    async fn delete_all_block_outputs(&self, instance_id: InstanceId) -> Result<u64, StorageError> {
        use super::outputs::lock_parent_on;

        let storage = self;

        let mut tx = super::helpers::begin_immediate(&storage.pool).await?;
        let result = async {
            lock_parent_on(&mut tx, instance_id).await?;
            let deleted = sqlx::query("DELETE FROM block_outputs WHERE instance_id=?1")
                .bind(instance_id.to_string())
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

        let storage = self;

        let mut tx = super::helpers::begin_immediate(&storage.pool).await?;
        let result = delete_sentinels_for_instance_on(&mut tx, instance_id).await;
        super::finish_transaction(tx, result).await
    }

    async fn delete_block_output_by_id(&self, id: Uuid) -> Result<(), StorageError> {
        use super::outputs::delete_owned_by_id_on;

        let storage = self;

        let mut tx = super::helpers::begin_immediate(&storage.pool).await?;
        let result = async {
            // Discover ownership without a child-row lock, then take the parent
            // before DELETE. Recheck ownership in the final DELETE predicate.
            let owner: Option<String> =
                sqlx::query_scalar("SELECT instance_id FROM block_outputs WHERE id=?1")
                    .bind(id.to_string())
                    .fetch_optional(&mut *tx)
                    .await?;
            if let Some(parent) = owner {
                let instance_id = InstanceId::from_uuid(
                    uuid::Uuid::parse_str(&parent)
                        .map_err(|error| StorageError::Query(error.to_string()))?,
                );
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
        type Row = (Option<String>, Option<String>, Option<String>, i64);

        let storage = self;

        let limit = i64::from(max_history_rows) + 1;
        let rows: Vec<Row> = sqlx::query_as(crate::current_outputs::REPLAY_KEYS_QUERY)
            .bind(instance_id.into_uuid().to_string())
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
            let id = uuid::Uuid::parse_str(&id)
                .map_err(|error| StorageError::Query(error.to_string()))?;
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

        let row = sqlx::query(
            "SELECT * FROM block_outputs WHERE instance_id = ?1 AND id = ?2
         AND output_ref IS NULL",
        )
        .bind(instance_id.into_uuid().to_string())
        .bind(id.to_string())
        .fetch_optional(&storage.pool)
        .await?;
        row.as_ref().map(row_to_output).transpose()
    }

    async fn get_outputs_page(
        &self,
        instance_id: InstanceId,
        limit: u32,
        offset: u64,
    ) -> Result<Vec<BlockOutput>, StorageError> {
        let storage = self;

        let rows = sqlx::query(
        "SELECT * FROM block_outputs WHERE instance_id=?1 ORDER BY created_at, id LIMIT ?2 OFFSET ?3",
    )
    .bind(instance_id.into_uuid().to_string())
    .bind(i64::from(limit))
    .bind(i64::try_from(offset).unwrap_or(i64::MAX))
    .fetch_all(&storage.pool)
    .await?;
        rows.iter().map(row_to_output).collect()
    }

    async fn copy_block_outputs(
        &self,
        src: InstanceId,
        dst: InstanceId,
        block_ids: &[BlockId],
    ) -> Result<u64, StorageError> {
        let storage = self;

        if block_ids.is_empty() {
            return Ok(0);
        }
        let mut qb = sqlx::QueryBuilder::new("SELECT * FROM block_outputs WHERE instance_id=");
        qb.push_bind(src.into_uuid().to_string());
        qb.push(" AND output_ref IS NULL AND block_id IN (");
        let mut sep = qb.separated(", ");
        for bid in block_ids {
            sep.push_bind(bid.as_str());
        }
        sep.push_unseparated(") ORDER BY created_at, id");
        let rows = qb.build().fetch_all(&storage.pool).await?;
        let outputs: Vec<BlockOutput> = rows.iter().map(row_to_output).collect::<Result<_, _>>()?;
        if outputs.is_empty() {
            return Ok(0);
        }

        // Single multi-row INSERT instead of one round-trip per row — fork-from
        // copies can span hundreds of outputs. Fresh UUIDs still come from Rust
        // (SQLite has no UUIDv7 generator). Chunked to stay under SQLite's
        // bind-parameter limit (default 32766; 8 binds per row).
        let mut tx = storage.pool.begin().await?;
        let dst_str = dst.into_uuid().to_string();
        for chunk in outputs.chunks(512) {
            let mut qb = sqlx::QueryBuilder::new(
                "INSERT INTO block_outputs (id,instance_id,block_id,output,output_ref,output_size,attempt,created_at) ",
            );
            let mut rows_values = Vec::with_capacity(chunk.len());
            for out in chunk {
                rows_values.push((
                    uuid::Uuid::now_v7().to_string(),
                    serde_json::to_string(&out.output)?,
                    ts(out.created_at),
                    out,
                ));
            }
            qb.push_values(
                rows_values.iter(),
                |mut b, (id, output_json, created, out)| {
                    b.push_bind(id)
                        .push_bind(&dst_str)
                        .push_bind(out.block_id.as_str())
                        .push_bind(output_json)
                        .push_bind(&out.output_ref)
                        .push_bind(out.output_size as i64)
                        .push_bind(out.attempt as i64)
                        .push_bind(created);
                },
            );
            qb.build().execute(&mut *tx).await?;
        }
        tx.commit().await?;
        Ok(outputs.len() as u64)
    }
}
