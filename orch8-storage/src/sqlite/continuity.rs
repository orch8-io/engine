use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Serialize, de::DeserializeOwned};
use sqlx::Row;

use super::helpers::ts;
use orch8_types::continuity::{
    CapsuleId, CapsuleManifest, ContinuationGrant, ContinuationGrantId, ContinuationGrantState,
    ContinuityExecution, ContinuityId, ContinuityLocation, ContinuityStream, EffectDispatchOutcome,
    EffectId, EffectReceipt, EffectState, ExecutionEpoch, ExecutionHandoff, HandoffId,
    HandoffState, HandoffSummary, PlacementDecision, PlacementDecisionId, ProvenanceEntry,
    RuntimeCapabilities, RuntimeId, StreamFrame, StreamId,
};
use orch8_types::continuity_advanced::{
    CompensationRunId, CompensationRunRecord, FederationEnvelope, LiveMigrationRecord,
    LiveMigrationSummary, MigrationPlanId, RecordedResidencyEvaluation, ResidencyEvaluationSummary,
};
use orch8_types::dlq::DlqIncidentReproduction;
use orch8_types::error::StorageError;
use orch8_types::ids::{BlockId, InstanceId, TenantId};
use orch8_types::instance::TaskInstance;

use super::SqliteStorage;
use crate::LiveMigrationTransition;

pub(super) fn encode<T: Serialize>(value: &T) -> Result<String, StorageError> {
    serde_json::to_string(value).map_err(StorageError::Serialization)
}

pub(super) fn decode<T: DeserializeOwned>(value: &str) -> Result<T, StorageError> {
    serde_json::from_str(value).map_err(StorageError::Serialization)
}

pub(super) fn state_name<T: Serialize>(value: T) -> Result<String, StorageError> {
    serde_json::to_value(value)
        .map_err(StorageError::Serialization)?
        .as_str()
        .map(ToOwned::to_owned)
        .ok_or_else(|| StorageError::Query("state did not serialize as a string".into()))
}

fn to_i64(value: u64, field: &str) -> Result<i64, StorageError> {
    i64::try_from(value)
        .map_err(|_| StorageError::Query(format!("{field} exceeds SQLite INTEGER range")))
}

// Use durable identity evidence and separate active-cut point lookups. A
// combined OR over captured/sealed/retired/acknowledged cuts cannot use the
// active partial indexes and would scan retained history on every owner CAS.
const OWNER_CAS_SQL: &str = "UPDATE continuity_executions
 SET epoch = ?, owner_runtime_id = ?, state = ?, record = ?, updated_at = ?
 WHERE tenant_id = ? AND continuity_id = ? AND epoch = ? AND owner_runtime_id = ?
 AND state <> 'compensating'
 AND (?11 IS NULL OR (state=?11 AND json_extract(record, '$.current_instance_id')=?10))
 AND NOT EXISTS (SELECT 1 FROM physical_instance_retirements retired WHERE retired.instance_id=?10)
 AND NOT EXISTS (SELECT 1 FROM capsule_source_cuts cut WHERE cut.source_instance_id=?10 AND cut.state IN ('captured','sealed'))
 AND NOT EXISTS (SELECT 1 FROM capsule_source_cuts cut WHERE cut.tenant_id=continuity_executions.tenant_id
   AND cut.continuity_id=continuity_executions.continuity_id AND cut.state IN ('captured','sealed') AND cut.state='captured')";

impl SqliteStorage {
    /// Fence the current execution and record the cloud migration ID atomically.
    pub async fn fence_for_cloud_migration(
        &self,
        owner: &ContinuityExecution,
        migration_id: &str,
    ) -> Result<Option<ContinuityExecution>, StorageError> {
        use orch8_types::continuity::OwnershipState;
        let id = owner.current_instance_id.to_string();
        let mut transaction = super::helpers::begin_immediate(&self.pool).await?;
        let next = ContinuityExecution {
            state: OwnershipState::Transferring,
            updated_at: Utc::now(),
            ..owner.clone()
        };
        let result = sqlx::query(OWNER_CAS_SQL)
            .bind(to_i64(owner.epoch.get(), "cloud migration epoch")?)
            .bind(owner.owner_runtime_id.to_string())
            .bind(state_name(next.state)?)
            .bind(encode(&next)?)
            .bind(next.updated_at.to_rfc3339())
            .bind(owner.tenant_id.as_str())
            .bind(owner.continuity_id.to_string())
            .bind(to_i64(owner.epoch.get(), "cloud migration epoch")?)
            .bind(owner.owner_runtime_id.to_string())
            .bind(&id)
            .bind(state_name(owner.state)?)
            .execute(&mut *transaction)
            .await?;
        if result.rows_affected() != 1 {
            return Ok(None);
        }
        let marker =
            serde_json::json!({"id": migration_id, "phase": "fenced", "at": next.updated_at});
        let result = sqlx::query(
            "UPDATE task_instances SET metadata = json_set(
                 CASE WHEN json_type(metadata) = 'object' THEN metadata ELSE '{}' END,
                 '$.orch8_migration', json(?1)
             ) WHERE id = ?2 AND tenant_id = ?3 AND state IN ('scheduled','waiting','paused')",
        )
        .bind(marker.to_string())
        .bind(&id)
        .bind(owner.tenant_id.as_str())
        .execute(&mut *transaction)
        .await?;
        if result.rows_affected() != 1 {
            return Ok(None);
        }
        transaction.commit().await?;
        Ok(Some(next))
    }
    /// Close the source intake under the same writer reservation as signal
    /// enqueue. Subsequent export reads can no longer miss a new signal.
    pub async fn close_cloud_migration_signal_window(
        &self,
        owner: &ContinuityExecution,
        migration_id: &str,
        target: &str,
    ) -> Result<(), StorageError> {
        let mut transaction = super::helpers::begin_immediate(&self.pool).await?;
        let updated = sqlx::query(
            "INSERT INTO cloud_migration_signal_cuts (instance_id,migration_id,target_base)
             SELECT id, ?3, ?4 FROM task_instances
             WHERE id=?1 AND tenant_id=?2 AND json_extract(metadata,'$.orch8_migration.id')=?3
               AND json_extract(metadata,'$.orch8_migration.phase')='fenced'
               AND EXISTS (
                 SELECT 1 FROM continuity_executions
                 WHERE tenant_id=?2 AND continuity_id=?5 AND epoch=?6 AND owner_runtime_id=?7
                   AND state='transferring' AND json_extract(record,'$.current_instance_id')=?1
               )
             ON CONFLICT(instance_id) DO UPDATE SET target_base=excluded.target_base
             WHERE cloud_migration_signal_cuts.migration_id=excluded.migration_id
               AND cloud_migration_signal_cuts.target_base=excluded.target_base",
        )
        .bind(owner.current_instance_id.to_string())
        .bind(owner.tenant_id.as_str())
        .bind(migration_id)
        .bind(target)
        .bind(owner.continuity_id.to_string())
        .bind(to_i64(owner.epoch.get(), "migration epoch")?)
        .bind(owner.owner_runtime_id.to_string())
        .execute(&mut *transaction)
        .await?;
        if updated.rows_affected() != 1 {
            return Err(StorageError::Conflict(
                "migration lost the source signal fence".into(),
            ));
        }
        transaction.commit().await?;
        Ok(())
    }
}

// Both lookup paths must agree on scope and indexed progress before returning
// a durable outcome, including when recovering a lost creation response.
fn compensation_run_from_row(
    row: &sqlx::sqlite::SqliteRow,
) -> Result<CompensationRunRecord, StorageError> {
    let record: CompensationRunRecord = decode(&row.try_get::<String, _>("record")?)?;
    if record.tenant_id.as_str() != row.try_get::<&str, _>("tenant_id")?
        || record.continuity_id.to_string() != row.try_get::<String, _>("continuity_id")?
        || record.id.to_string() != row.try_get::<String, _>("id")?
        || state_name(record.state)? != row.try_get::<String, _>("state")?
        || to_i64(record.version, "compensation version")? != row.try_get::<i64, _>("version")?
    {
        return Err(StorageError::Constraint(
            "compensation record scope or index mismatch".into(),
        ));
    }
    Ok(record)
}

pub(super) async fn delete_receipts_for_blocks_on(
    conn: &mut sqlx::SqliteConnection,
    tenant_id: &TenantId,
    instance_id: InstanceId,
    block_ids: &[orch8_types::ids::BlockId],
) -> Result<u64, StorageError> {
    if block_ids.is_empty() {
        return Ok(0);
    }
    let mut qb = sqlx::QueryBuilder::new("DELETE FROM effect_receipts WHERE tenant_id=");
    qb.push_bind(tenant_id.as_str());
    qb.push(" AND instance_id=");
    qb.push_bind(instance_id.to_string());
    qb.push(" AND json_extract(record, '$.block_id') IN (");
    let mut sep = qb.separated(", ");
    for block_id in block_ids {
        sep.push_bind(block_id.as_str());
    }
    sep.push_unseparated(")");
    let result = qb.build().execute(&mut *conn).await?;
    Ok(result.rows_affected())
}

pub(super) async fn create_execution_on(
    conn: &mut sqlx::SqliteConnection,
    execution: &ContinuityExecution,
) -> Result<(), StorageError> {
    let location = ContinuityLocation {
        continuity_id: execution.continuity_id,
        tenant_id: execution.tenant_id.clone(),
        epoch: execution.epoch,
        runtime_id: execution.owner_runtime_id,
        instance_id: execution.current_instance_id,
        handoff_id: None,
        entered_at: execution.updated_at,
    };
    super::portable_effects::check_namespace_on(conn, execution).await?;
    sqlx::query(
        "INSERT INTO continuity_executions
         (continuity_id, tenant_id, epoch, owner_runtime_id, state, record, updated_at)
         VALUES (?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(execution.continuity_id.to_string())
    .bind(execution.tenant_id.as_str())
    .bind(to_i64(execution.epoch.get(), "epoch")?)
    .bind(execution.owner_runtime_id.to_string())
    .bind(state_name(execution.state)?)
    .bind(encode(execution)?)
    .bind(execution.updated_at.to_rfc3339())
    .execute(&mut *conn)
    .await
    .map_err(|error| StorageError::Query(error.to_string()))?;
    sqlx::query(
        "INSERT INTO continuity_locations
         (tenant_id, continuity_id, epoch, runtime_id, instance_id, handoff_id, record, entered_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(execution.tenant_id.as_str())
    .bind(execution.continuity_id.to_string())
    .bind(to_i64(execution.epoch.get(), "location epoch")?)
    .bind(execution.owner_runtime_id.to_string())
    .bind(execution.current_instance_id.to_string())
    .bind(Option::<String>::None)
    .bind(encode(&location)?)
    .bind(execution.updated_at.to_rfc3339())
    .execute(&mut *conn)
    .await
    .map_err(|error| StorageError::Query(error.to_string()))?;
    Ok(())
}

pub(super) async fn insert_receipt_on<'e>(
    executor: impl sqlx::Executor<'e, Database = sqlx::Sqlite>,
    receipt: &EffectReceipt,
) -> Result<(), StorageError> {
    sqlx::query(
        "INSERT INTO effect_receipts
         (id, continuity_id, tenant_id, instance_id, state, record, created_at, updated_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(receipt.id.to_string())
    .bind(receipt.continuity_id.to_string())
    .bind(receipt.tenant_id.as_str())
    .bind(receipt.instance_id.to_string())
    .bind(state_name(receipt.state)?)
    .bind(encode(receipt)?)
    .bind(receipt.created_at.to_rfc3339())
    .bind(receipt.updated_at.to_rfc3339())
    .execute(executor)
    .await
    .map_err(|error| StorageError::Query(error.to_string()))?;
    Ok(())
}

#[async_trait]
impl crate::ContinuityStore for SqliteStorage {
    async fn park_instance_for_ownership(
        &self,
        command: &crate::ownership_parking::OwnershipPark,
    ) -> Result<bool, StorageError> {
        super::ownership_parking::park(self, command).await
    }

    async fn is_delegation_proxy_quarantined(
        &self,
        instance_id: InstanceId,
    ) -> Result<bool, StorageError> {
        Ok(sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM delegation_proxy_quarantines WHERE instance_id=?1)",
        )
        .bind(instance_id.to_string())
        .fetch_one(&self.pool)
        .await?)
    }
    async fn get_published_delegation_input(
        &self,
        tenant: &TenantId,
        task: uuid::Uuid,
    ) -> Result<Option<crate::delegation_input::PublishedDelegationInput>, StorageError> {
        super::delegation_inputs::read(self, tenant, task).await
    }
    async fn get_published_delegation_definition(
        &self,
        tenant: &TenantId,
        task: uuid::Uuid,
    ) -> Result<Option<crate::delegation_definition::PublishedDelegationDefinition>, StorageError>
    {
        super::delegation_publication::definition(self, tenant, task).await
    }
    async fn get_delegation_publication(
        &self,
        tenant: &TenantId,
        id: uuid::Uuid,
    ) -> Result<Option<crate::delegation_publication::DelegationPublication>, StorageError> {
        super::delegation_publication::get(self, tenant, id).await
    }
    async fn publish_delegation(
        &self,
        intent: &crate::delegation_publication::DelegationPublishIntent,
    ) -> Result<crate::delegation_publication::DelegationPublishResult, StorageError> {
        super::delegation_publication::publish(self, intent).await
    }

    async fn is_physical_instance_retired(
        &self,
        instance_id: InstanceId,
    ) -> Result<bool, StorageError> {
        sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM physical_instance_retirements WHERE instance_id=?1)",
        )
        .bind(instance_id.to_string())
        .fetch_one(&self.pool)
        .await
        .map_err(Into::into)
    }

    async fn create_continuity_execution(
        &self,
        execution: &ContinuityExecution,
    ) -> Result<(), StorageError> {
        let mut transaction = super::helpers::begin_immediate(&self.pool).await?;
        create_execution_on(&mut transaction, execution).await?;
        transaction
            .commit()
            .await
            .map_err(|error| StorageError::Query(error.to_string()))?;
        Ok(())
    }

    async fn get_continuity_execution(
        &self,
        tenant_id: &TenantId,
        id: ContinuityId,
    ) -> Result<Option<ContinuityExecution>, StorageError> {
        let row = sqlx::query(
            "SELECT record FROM continuity_executions WHERE tenant_id = ? AND continuity_id = ?",
        )
        .bind(tenant_id.as_str())
        .bind(id.to_string())
        .fetch_optional(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        row.map(|row| decode(&row.get::<String, _>("record")))
            .transpose()
    }

    async fn get_continuity_execution_by_instance(
        &self,
        tenant_id: &TenantId,
        instance_id: InstanceId,
    ) -> Result<Option<ContinuityExecution>, StorageError> {
        let row = sqlx::query(
            "SELECT record FROM continuity_executions
             WHERE tenant_id = ? AND json_extract(record, '$.current_instance_id') = ?",
        )
        .bind(tenant_id.as_str())
        .bind(instance_id.to_string())
        .fetch_optional(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        row.map(|row| decode(&row.get::<String, _>("record")))
            .transpose()
    }

    async fn get_continuity_execution_touching_instance(
        &self,
        tenant_id: &TenantId,
        instance_id: InstanceId,
    ) -> Result<Option<ContinuityExecution>, StorageError> {
        // A quarantined import already belongs to the source namespace even
        // when the source owner still points at another runtime-local instance.
        let imported=sqlx::query("SELECT ce.record FROM capsule_effect_imports p JOIN continuity_executions ce ON ce.tenant_id=p.tenant_id AND ce.continuity_id=p.continuity_id WHERE p.tenant_id=?1 AND p.instance_id=?2 LIMIT 1")
            .bind(tenant_id.as_str()).bind(instance_id.to_string()).fetch_optional(&self.pool).await?;
        if let Some(row) = imported {
            return decode(&row.get::<String, _>("record")).map(Some);
        }
        // Current owner first (indexed on the current-instance expression),
        // then the location history (indexed on tenant + instance); see the
        // Postgres twin for why these are two lookups rather than `OR EXISTS`.
        if let Some(current) = self
            .get_continuity_execution_by_instance(tenant_id, instance_id)
            .await?
        {
            return Ok(Some(current));
        }
        let row = sqlx::query(
            "SELECT ce.record FROM continuity_locations cl
             JOIN continuity_executions ce
               ON ce.tenant_id = cl.tenant_id AND ce.continuity_id = cl.continuity_id
             WHERE cl.tenant_id = ?1 AND cl.instance_id = ?2
             LIMIT 1",
        )
        .bind(tenant_id.as_str())
        .bind(instance_id.to_string())
        .fetch_optional(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        row.map(|row| decode(&row.get::<String, _>("record")))
            .transpose()
    }

    async fn list_continuity_locations(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
        limit: u32,
    ) -> Result<Vec<ContinuityLocation>, StorageError> {
        let rows = sqlx::query(
            "SELECT record FROM continuity_locations
             WHERE tenant_id = ? AND continuity_id = ?
             ORDER BY epoch ASC LIMIT ?",
        )
        .bind(tenant_id.as_str())
        .bind(continuity_id.to_string())
        .bind(i64::from(limit.min(10_000)))
        .fetch_all(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        rows.into_iter()
            .map(|row| decode(&row.get::<String, _>("record")))
            .collect()
    }

    async fn cas_continuity_owner(
        &self,
        tenant_id: &TenantId,
        id: ContinuityId,
        expected_epoch: ExecutionEpoch,
        expected_owner: RuntimeId,
        next: &ContinuityExecution,
    ) -> Result<bool, StorageError> {
        if next.tenant_id != *tenant_id || next.continuity_id != id {
            return Err(StorageError::Constraint(
                "continuity owner CAS identity mismatch".into(),
            ));
        }
        let mut transaction = super::helpers::begin_immediate(&self.pool).await?;
        let result = sqlx::query(OWNER_CAS_SQL)
            .bind(to_i64(next.epoch.get(), "next epoch")?)
            .bind(next.owner_runtime_id.to_string())
            .bind(state_name(next.state)?)
            .bind(encode(next)?)
            .bind(next.updated_at.to_rfc3339())
            .bind(tenant_id.as_str())
            .bind(id.to_string())
            .bind(to_i64(expected_epoch.get(), "expected epoch")?)
            .bind(expected_owner.to_string())
            .bind(next.current_instance_id.to_string())
            .bind(Option::<&str>::None)
            .execute(&mut *transaction)
            .await
            .map_err(|error| StorageError::Query(error.to_string()))?;
        if result.rows_affected() != 1 {
            transaction
                .rollback()
                .await
                .map_err(|error| StorageError::Query(error.to_string()))?;
            return Ok(false);
        }
        if next.epoch > expected_epoch {
            let location = ContinuityLocation {
                continuity_id: next.continuity_id,
                tenant_id: next.tenant_id.clone(),
                epoch: next.epoch,
                runtime_id: next.owner_runtime_id,
                instance_id: next.current_instance_id,
                handoff_id: None,
                entered_at: next.updated_at,
            };
            sqlx::query(
                "INSERT INTO continuity_locations
                 (tenant_id, continuity_id, epoch, runtime_id, instance_id, handoff_id, record, entered_at)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            )
            .bind(tenant_id.as_str())
            .bind(next.continuity_id.to_string())
            .bind(to_i64(next.epoch.get(), "location epoch")?)
            .bind(next.owner_runtime_id.to_string())
            .bind(next.current_instance_id.to_string())
            .bind(Option::<String>::None)
            .bind(encode(&location)?)
            .bind(next.updated_at.to_rfc3339())
            .execute(&mut *transaction)
            .await
            .map_err(|error| StorageError::Query(error.to_string()))?;
        }
        transaction
            .commit()
            .await
            .map_err(|error| StorageError::Query(error.to_string()))?;
        Ok(true)
    }

    async fn release_migrated_instance(
        &self,
        staged: &ContinuityExecution,
        state: &orch8_types::migration::MigratedInstanceState,
    ) -> Result<bool, StorageError> {
        use orch8_types::continuity::OwnershipState;
        let id = staged.current_instance_id;
        if staged.state != OwnershipState::Transferring || !state.belongs_to(id) {
            return Err(StorageError::Constraint(
                "invalid migration state or owner".into(),
            ));
        }
        let mut transaction = super::helpers::begin_immediate(&self.pool).await?;
        let owner = ContinuityExecution {
            state: OwnershipState::Owned,
            updated_at: Utc::now(),
            ..staged.clone()
        };
        let result = sqlx::query(OWNER_CAS_SQL)
            .bind(to_i64(owner.epoch.get(), "migration epoch")?)
            .bind(owner.owner_runtime_id.to_string())
            .bind(state_name(owner.state)?)
            .bind(encode(&owner)?)
            .bind(owner.updated_at.to_rfc3339())
            .bind(owner.tenant_id.as_str())
            .bind(owner.continuity_id.to_string())
            .bind(to_i64(staged.epoch.get(), "staged epoch")?)
            .bind(staged.owner_runtime_id.to_string())
            .bind(id.to_string())
            .bind("transferring")
            .execute(&mut *transaction)
            .await?;
        if result.rows_affected() != 1 {
            return Ok(false);
        }
        for key in &state.instance_kv {
            super::kv_state::restore_on(&mut transaction, key).await?;
        }
        for checkpoint in &state.checkpoints {
            super::checkpoints::save_on(&mut transaction, checkpoint).await?;
        }
        transaction.commit().await?;
        Ok(true)
    }

    async fn create_handoff(&self, handoff: &ExecutionHandoff) -> Result<(), StorageError> {
        sqlx::query(
            "INSERT INTO execution_handoffs
             (id, continuity_id, tenant_id, state, version, record, created_at, updated_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(handoff.id.to_string())
        .bind(handoff.continuity_id.to_string())
        .bind(handoff.tenant_id.as_str())
        .bind(state_name(handoff.state)?)
        .bind(to_i64(handoff.version, "handoff version")?)
        .bind(encode(handoff)?)
        .bind(handoff.created_at.to_rfc3339())
        .bind(handoff.updated_at.to_rfc3339())
        .execute(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        Ok(())
    }

    async fn get_handoff(
        &self,
        tenant_id: &TenantId,
        id: HandoffId,
    ) -> Result<Option<ExecutionHandoff>, StorageError> {
        let row =
            sqlx::query("SELECT record FROM execution_handoffs WHERE tenant_id = ? AND id = ?")
                .bind(tenant_id.as_str())
                .bind(id.to_string())
                .fetch_optional(&self.pool)
                .await
                .map_err(|error| StorageError::Query(error.to_string()))?;
        row.map(|row| decode(&row.get::<String, _>("record")))
            .transpose()
    }

    async fn list_handoffs(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
        before: Option<HandoffId>,
        limit: u32,
    ) -> Result<Vec<HandoffSummary>, StorageError> {
        let cursor_filter = if before.is_some() {
            "AND (created_at, id) < (
                SELECT created_at, id FROM execution_handoffs
                WHERE tenant_id = ?1 AND continuity_id = ?2 AND id = ?3
            )"
        } else {
            "AND ?3 IS NULL"
        };
        let query = format!(
            "SELECT json_object(
                 'id', id, 'continuity_id', continuity_id, 'tenant_id', tenant_id,
                 'state', state, 'created_at', created_at, 'updated_at', updated_at,
                 'source_runtime_id', json_extract(record, '$.source_runtime_id'), 'destination_runtime_id', json_extract(record, '$.destination_runtime_id')
             ) AS summary
             FROM execution_handoffs
             WHERE tenant_id = ?1 AND continuity_id = ?2 {cursor_filter}
             ORDER BY created_at DESC, id DESC LIMIT ?4"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(tenant_id.as_str())
            .bind(continuity_id.to_string())
            .bind(before.map(|id| id.to_string()))
            .bind(i64::from(limit))
            .fetch_all(&self.pool)
            .await?;
        rows.into_iter()
            .map(|row| decode(&row.try_get::<String, _>("summary")?))
            .collect()
    }

    async fn cas_handoff(
        &self,
        tenant_id: &TenantId,
        id: HandoffId,
        expected_state: HandoffState,
        expected_version: u64,
        next: &ExecutionHandoff,
    ) -> Result<bool, StorageError> {
        let result = sqlx::query(
            "UPDATE execution_handoffs SET state = ?, version = ?, record = ?, updated_at = ?
             WHERE tenant_id = ? AND id = ? AND state = ? AND version = ?",
        )
        .bind(state_name(next.state)?)
        .bind(to_i64(next.version, "next handoff version")?)
        .bind(encode(next)?)
        .bind(next.updated_at.to_rfc3339())
        .bind(tenant_id.as_str())
        .bind(id.to_string())
        .bind(state_name(expected_state)?)
        .bind(to_i64(expected_version, "expected handoff version")?)
        .execute(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        Ok(result.rows_affected() == 1)
    }

    async fn accept_handoff(
        &self,
        tenant_id: &TenantId,
        expected_handoff: &ExecutionHandoff,
        accepted_handoff: &ExecutionHandoff,
        expected_execution: &ContinuityExecution,
        accepted_execution: &ContinuityExecution,
    ) -> Result<bool, StorageError> {
        let mut transaction = self
            .pool
            .begin()
            .await
            .map_err(|error| StorageError::Query(error.to_string()))?;
        let ownership = sqlx::query(
            "UPDATE continuity_executions
             SET epoch = ?, owner_runtime_id = ?, state = ?, record = ?, updated_at = ?
             WHERE tenant_id = ? AND continuity_id = ? AND epoch = ?
               AND owner_runtime_id = ? AND state = ? AND state <> 'compensating'",
        )
        .bind(to_i64(accepted_execution.epoch.get(), "accepted epoch")?)
        .bind(accepted_execution.owner_runtime_id.to_string())
        .bind(state_name(accepted_execution.state)?)
        .bind(encode(accepted_execution)?)
        .bind(accepted_execution.updated_at.to_rfc3339())
        .bind(tenant_id.as_str())
        .bind(expected_execution.continuity_id.to_string())
        .bind(to_i64(expected_execution.epoch.get(), "expected epoch")?)
        .bind(expected_execution.owner_runtime_id.to_string())
        .bind(state_name(expected_execution.state)?)
        .execute(&mut *transaction)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        if ownership.rows_affected() != 1 {
            transaction
                .rollback()
                .await
                .map_err(|error| StorageError::Query(error.to_string()))?;
            return Ok(false);
        }
        let handoff = sqlx::query(
            "UPDATE execution_handoffs SET state = ?, version = ?, record = ?, updated_at = ?
             WHERE tenant_id = ? AND id = ? AND state = ? AND version = ?",
        )
        .bind(state_name(accepted_handoff.state)?)
        .bind(to_i64(
            accepted_handoff.version,
            "accepted handoff version",
        )?)
        .bind(encode(accepted_handoff)?)
        .bind(accepted_handoff.updated_at.to_rfc3339())
        .bind(tenant_id.as_str())
        .bind(expected_handoff.id.to_string())
        .bind(state_name(expected_handoff.state)?)
        .bind(to_i64(
            expected_handoff.version,
            "expected handoff version",
        )?)
        .execute(&mut *transaction)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        if handoff.rows_affected() != 1 {
            transaction
                .rollback()
                .await
                .map_err(|error| StorageError::Query(error.to_string()))?;
            return Ok(false);
        }
        let location = ContinuityLocation {
            continuity_id: accepted_execution.continuity_id,
            tenant_id: accepted_execution.tenant_id.clone(),
            epoch: accepted_execution.epoch,
            runtime_id: accepted_execution.owner_runtime_id,
            instance_id: accepted_execution.current_instance_id,
            handoff_id: Some(accepted_handoff.id),
            entered_at: accepted_execution.updated_at,
        };
        sqlx::query(
            "INSERT INTO continuity_locations
             (tenant_id, continuity_id, epoch, runtime_id, instance_id, handoff_id, record, entered_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(tenant_id.as_str())
        .bind(accepted_execution.continuity_id.to_string())
        .bind(to_i64(accepted_execution.epoch.get(), "location epoch")?)
        .bind(accepted_execution.owner_runtime_id.to_string())
        .bind(accepted_execution.current_instance_id.to_string())
        .bind(accepted_handoff.id.to_string())
        .bind(encode(&location)?)
        .bind(accepted_execution.updated_at.to_rfc3339())
        .execute(&mut *transaction)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        transaction
            .commit()
            .await
            .map_err(|error| StorageError::Query(error.to_string()))?;
        Ok(true)
    }

    async fn commit_handoff_export(
        &self,
        tenant_id: &TenantId,
        expected_handoff: &ExecutionHandoff,
        exported_handoff: &ExecutionHandoff,
        expected_execution: &ContinuityExecution,
        transferring_execution: &ContinuityExecution,
    ) -> Result<bool, StorageError> {
        commit_export(
            self,
            tenant_id,
            expected_handoff,
            exported_handoff,
            expected_execution,
            transferring_execution,
            None,
        )
        .await
    }

    async fn commit_handoff_export_with_provenance(
        &self,
        tenant_id: &TenantId,
        expected_handoff: &ExecutionHandoff,
        exported_handoff: &ExecutionHandoff,
        expected_execution: &ContinuityExecution,
        transferring_execution: &ContinuityExecution,
        provenance: &ProvenanceEntry,
    ) -> Result<bool, StorageError> {
        commit_export(
            self,
            tenant_id,
            expected_handoff,
            exported_handoff,
            expected_execution,
            transferring_execution,
            Some(provenance),
        )
        .await
    }

    async fn resume_handoff(
        &self,
        tenant_id: &TenantId,
        expected_handoff: &ExecutionHandoff,
        resumed_handoff: &ExecutionHandoff,
        destination_instance_id: InstanceId,
    ) -> Result<bool, StorageError> {
        let mut transaction = self
            .pool
            .begin()
            .await
            .map_err(|error| StorageError::Query(error.to_string()))?;
        let now = resumed_handoff.updated_at.to_rfc3339();
        let instance = sqlx::query(
            "UPDATE task_instances SET state = 'scheduled', next_fire_at = ?, updated_at = ?
             WHERE id = ? AND tenant_id = ? AND state = 'paused'",
        )
        .bind(&now)
        .bind(&now)
        .bind(destination_instance_id.to_string())
        .bind(tenant_id.as_str())
        .execute(&mut *transaction)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        if instance.rows_affected() != 1 {
            transaction
                .rollback()
                .await
                .map_err(|error| StorageError::Query(error.to_string()))?;
            return Ok(false);
        }
        let handoff = sqlx::query(
            "UPDATE execution_handoffs SET state = ?, version = ?, record = ?, updated_at = ?
             WHERE tenant_id = ? AND id = ? AND state = ? AND version = ?",
        )
        .bind(state_name(resumed_handoff.state)?)
        .bind(to_i64(resumed_handoff.version, "resumed handoff version")?)
        .bind(encode(resumed_handoff)?)
        .bind(&now)
        .bind(tenant_id.as_str())
        .bind(expected_handoff.id.to_string())
        .bind(state_name(expected_handoff.state)?)
        .bind(to_i64(
            expected_handoff.version,
            "expected handoff version",
        )?)
        .execute(&mut *transaction)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        if handoff.rows_affected() != 1 {
            transaction
                .rollback()
                .await
                .map_err(|error| StorageError::Query(error.to_string()))?;
            return Ok(false);
        }
        transaction
            .commit()
            .await
            .map_err(|error| StorageError::Query(error.to_string()))?;
        Ok(true)
    }

    async fn save_capsule_manifest(&self, manifest: &CapsuleManifest) -> Result<(), StorageError> {
        let result = sqlx::query(
            "INSERT INTO execution_capsules (id, continuity_id, tenant_id, expires_at, manifest)
             VALUES (?, ?, ?, ?, ?)
             ON CONFLICT(id) DO NOTHING",
        )
        .bind(manifest.capsule_id.to_string())
        .bind(manifest.continuity_id.to_string())
        .bind(manifest.tenant_id.as_str())
        .bind(manifest.expires_at.to_rfc3339())
        .bind(encode(manifest)?)
        .execute(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        if result.rows_affected() == 0
            && self
                .get_capsule_manifest(&manifest.tenant_id, manifest.capsule_id)
                .await?
                .as_ref()
                != Some(manifest)
        {
            return Err(StorageError::Query(
                "capsule id is already bound to a different manifest".into(),
            ));
        }
        Ok(())
    }

    async fn get_capsule_manifest(
        &self,
        tenant_id: &TenantId,
        id: CapsuleId,
    ) -> Result<Option<CapsuleManifest>, StorageError> {
        let row =
            sqlx::query("SELECT manifest FROM execution_capsules WHERE tenant_id = ? AND id = ?")
                .bind(tenant_id.as_str())
                .bind(id.to_string())
                .fetch_optional(&self.pool)
                .await
                .map_err(|error| StorageError::Query(error.to_string()))?;
        row.map(|row| decode(&row.get::<String, _>("manifest")))
            .transpose()
    }

    async fn import_capsule_instance(
        &self,
        capsule_id: CapsuleId,
        destination_runtime_id: RuntimeId,
        instance: &TaskInstance,
        checkpoint: &orch8_types::checkpoint::Checkpoint,
    ) -> Result<InstanceId, StorageError> {
        self.import_capsule_instance_with_outputs(
            capsule_id,
            destination_runtime_id,
            instance,
            checkpoint,
            &[],
        )
        .await
    }

    async fn import_capsule_instance_with_outputs(
        &self,
        capsule_id: CapsuleId,
        destination_runtime_id: RuntimeId,
        instance: &TaskInstance,
        checkpoint: &orch8_types::checkpoint::Checkpoint,
        outputs: &[orch8_types::output::BlockOutput],
    ) -> Result<InstanceId, StorageError> {
        self.import_capsule_snapshot(
            capsule_id,
            destination_runtime_id,
            &crate::restore::InstanceSnapshot {
                instance: instance.clone(),
                nodes: Vec::new(),
                outputs: outputs.to_vec(),
                payloads: Vec::new(),
            },
            checkpoint,
        )
        .await
    }

    async fn import_capsule_snapshot(
        &self,
        capsule_id: CapsuleId,
        destination_runtime_id: RuntimeId,
        snapshot: &crate::restore::InstanceSnapshot,
        checkpoint: &orch8_types::checkpoint::Checkpoint,
    ) -> Result<InstanceId, StorageError> {
        self.import_capsule_recovery(
            capsule_id,
            destination_runtime_id,
            snapshot,
            checkpoint,
            None,
        )
        .await
    }

    async fn prepare_local_migration_snapshot(
        &self,
        request: &crate::local_migration::LocalMigrationSnapshotRequest,
    ) -> Result<crate::local_migration::LocalMigrationSnapshotCapture, StorageError> {
        super::local_migration::prepare(self, request).await
    }

    async fn capture_capsule_cut(
        &self,
        request: &crate::capsule_export::CapsuleCutRequest,
    ) -> Result<crate::capsule_export::CapsuleCutCapture, StorageError> {
        super::capsule_export::capture(self, request).await
    }
    async fn seal_capsule_cut(
        &self,
        tenant: &TenantId,
        id: CapsuleId,
        manifest: &CapsuleManifest,
        sealed: &[u8],
    ) -> Result<crate::capsule_export::CapsuleSourceCut, StorageError> {
        super::capsule_export::seal(self, tenant, id, manifest, sealed).await
    }
    async fn abort_preparing_capsule_cut(
        &self,
        tenant: &TenantId,
        id: CapsuleId,
    ) -> Result<bool, StorageError> {
        super::capsule_export::abort(self, tenant, id).await
    }

    async fn acknowledge_capsule_cut(
        &self,
        tenant: &TenantId,
        id: CapsuleId,
        accepted: &ContinuityExecution,
    ) -> Result<crate::capsule_export::CapsuleCutReceipt, StorageError> {
        super::capsule_export::acknowledge(self, tenant, id, accepted).await
    }

    async fn capsule_cut_publishable(
        &self,
        tenant: &TenantId,
        id: CapsuleId,
    ) -> Result<bool, StorageError> {
        super::capsule_export::publishable(self, tenant, id).await
    }
    async fn claim_retired_capsule_artifacts(
        &self,
        now: DateTime<Utc>,
        retry_at: DateTime<Utc>,
        limit: u32,
    ) -> Result<Vec<String>, StorageError> {
        super::capsule_export::claim_retired_artifacts(self, now, retry_at, limit).await
    }

    async fn activate_capsule_import(
        &self,
        tenant: &TenantId,
        capsule: CapsuleId,
        runtime: RuntimeId,
        instance: InstanceId,
        now: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        super::capsule_activation::activate(self, tenant, capsule, runtime, instance, now).await
    }

    async fn import_capsule_recovery(
        &self,
        capsule_id: CapsuleId,
        destination_runtime_id: RuntimeId,
        snapshot: &crate::restore::InstanceSnapshot,
        checkpoint: &orch8_types::checkpoint::Checkpoint,
        effects: Option<&crate::portable_effects::CapsuleEffectImport>,
    ) -> Result<InstanceId, StorageError> {
        if let Some(effects) = effects {
            effects.validate(snapshot.instance.sequence_id)?;
            if effects.source.tenant_id != snapshot.instance.tenant_id
                || effects.source.current_instance_id == snapshot.instance.id
            {
                return Err(StorageError::Constraint(
                    "portable effect destination identity mismatch".into(),
                ));
            }
        }
        let nodes = snapshot.checked_nodes()?;
        let instance = &snapshot.instance;
        let outputs = &snapshot.outputs;
        crate::restore::validate_capsule_output_import(instance, checkpoint, outputs)?;
        let mut transaction = self
            .pool
            .begin()
            .await
            .map_err(|error| StorageError::Query(error.to_string()))?;
        let claim = sqlx::query(
            "INSERT OR IGNORE INTO capsule_imports
             (tenant_id,capsule_id,destination_runtime_id,instance_id,imported_at)
             VALUES (?,?,?,?,?)",
        )
        .bind(instance.tenant_id.as_str())
        .bind(capsule_id.to_string())
        .bind(destination_runtime_id.to_string())
        .bind(instance.id.to_string())
        .bind(instance.created_at.to_rfc3339())
        .execute(&mut *transaction)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        if claim.rows_affected() == 0 {
            transaction
                .rollback()
                .await
                .map_err(|error| StorageError::Query(error.to_string()))?;
            let row = sqlx::query(
                "SELECT instance_id FROM capsule_imports
                 WHERE tenant_id=? AND capsule_id=? AND destination_runtime_id=?",
            )
            .bind(instance.tenant_id.as_str())
            .bind(capsule_id.to_string())
            .bind(destination_runtime_id.to_string())
            .fetch_one(&self.pool)
            .await
            .map_err(|error| StorageError::Query(error.to_string()))?;
            let id = row
                .get::<String, _>("instance_id")
                .parse::<uuid::Uuid>()
                .map(InstanceId::from_uuid)
                .map_err(|error| StorageError::Query(error.to_string()))?;
            super::portable_effects::check_replay(
                self,
                &instance.tenant_id,
                capsule_id,
                destination_runtime_id,
                id,
                effects,
            )
            .await?;
            return Ok(id);
        }
        super::instances::bind_instance_insert(
            sqlx::query(super::instances::INSTANCE_INSERT_SQL),
            instance,
        )?
        .execute(&mut *transaction)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        sqlx::query(
            "INSERT INTO checkpoints (id,instance_id,checkpoint_data,created_at)
             VALUES (?,?,?,?)",
        )
        .bind(checkpoint.id.to_string())
        .bind(checkpoint.instance_id.to_string())
        .bind(serde_json::to_string(&checkpoint.checkpoint_data)?)
        .bind(checkpoint.created_at.to_rfc3339())
        .execute(&mut *transaction)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        for node in nodes {
            super::execution_tree::create_node_on(&mut transaction, node).await?;
        }
        for entry in &snapshot.payloads {
            super::externalized_snapshot::restore_on(&mut transaction, entry).await?;
        }
        for output in outputs {
            super::outputs::save_on(&mut transaction, output).await?;
        }
        if let Some(effects) = effects {
            super::portable_effects::import_on(
                &mut transaction,
                capsule_id,
                destination_runtime_id,
                instance,
                effects,
            )
            .await?;
        }
        transaction
            .commit()
            .await
            .map_err(|error| StorageError::Query(error.to_string()))?;
        Ok(instance.id)
    }

    async fn is_capsule_import_instance(
        &self,
        tenant_id: &TenantId,
        capsule_id: CapsuleId,
        destination_runtime_id: RuntimeId,
        instance_id: InstanceId,
    ) -> Result<bool, StorageError> {
        let exists = sqlx::query_scalar::<_, i64>(
            "SELECT EXISTS(SELECT 1 FROM capsule_imports
             WHERE tenant_id=? AND capsule_id=? AND destination_runtime_id=?
               AND instance_id=?)",
        )
        .bind(tenant_id.as_str())
        .bind(capsule_id.to_string())
        .bind(destination_runtime_id.to_string())
        .bind(instance_id.to_string())
        .fetch_one(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        Ok(exists != 0)
    }

    async fn record_external_capsule_import(
        &self,
        tenant_id: &TenantId,
        capsule_id: CapsuleId,
        destination_runtime_id: RuntimeId,
        instance_id: InstanceId,
        imported_at: DateTime<Utc>,
    ) -> Result<InstanceId, StorageError> {
        let inserted = sqlx::query(
            "INSERT OR IGNORE INTO capsule_imports
             (tenant_id,capsule_id,destination_runtime_id,instance_id,imported_at)
             VALUES (?,?,?,?,?)",
        )
        .bind(tenant_id.as_str())
        .bind(capsule_id.to_string())
        .bind(destination_runtime_id.to_string())
        .bind(instance_id.to_string())
        .bind(imported_at.to_rfc3339())
        .execute(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        if inserted.rows_affected() == 1 {
            return Ok(instance_id);
        }
        let row = sqlx::query(
            "SELECT instance_id FROM capsule_imports
             WHERE tenant_id=? AND capsule_id=? AND destination_runtime_id=?",
        )
        .bind(tenant_id.as_str())
        .bind(capsule_id.to_string())
        .bind(destination_runtime_id.to_string())
        .fetch_optional(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        let row = row.ok_or_else(|| {
            StorageError::Conflict(
                "external instance id is already bound to another capsule import".into(),
            )
        })?;
        row.get::<String, _>("instance_id")
            .parse::<uuid::Uuid>()
            .map(InstanceId::from_uuid)
            .map_err(|error| StorageError::Query(error.to_string()))
    }

    async fn upsert_runtime_capabilities(
        &self,
        tenant_id: &TenantId,
        capabilities: &RuntimeCapabilities,
    ) -> Result<(), StorageError> {
        sqlx::query(
            "INSERT INTO runtime_capabilities
             (tenant_id, runtime_id, observed_at, expires_at, record) VALUES (?, ?, ?, ?, ?)
             ON CONFLICT(tenant_id, runtime_id) DO UPDATE SET
             observed_at = excluded.observed_at, expires_at = excluded.expires_at,
             record = excluded.record
             WHERE excluded.observed_at >= runtime_capabilities.observed_at",
        )
        .bind(tenant_id.as_str())
        .bind(capabilities.runtime_id.to_string())
        .bind(capabilities.observed_at.to_rfc3339())
        .bind(capabilities.expires_at.to_rfc3339())
        .bind(encode(capabilities)?)
        .execute(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        Ok(())
    }

    async fn list_runtime_capabilities(
        &self,
        tenant_id: &TenantId,
        observed_after: DateTime<Utc>,
        limit: u32,
    ) -> Result<Vec<RuntimeCapabilities>, StorageError> {
        let rows = sqlx::query(
            "SELECT record FROM runtime_capabilities
             WHERE tenant_id = ? AND expires_at > ? ORDER BY observed_at DESC LIMIT ?",
        )
        .bind(tenant_id.as_str())
        .bind(observed_after.to_rfc3339())
        .bind(i64::from(limit.min(1_000)))
        .fetch_all(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        rows.into_iter()
            .map(|row| decode(&row.get::<String, _>("record")))
            .collect()
    }

    async fn get_runtime_capability(
        &self,
        tenant_id: &TenantId,
        runtime_id: RuntimeId,
        observed_after: DateTime<Utc>,
    ) -> Result<Option<RuntimeCapabilities>, StorageError> {
        let row = sqlx::query(
            "SELECT record FROM runtime_capabilities
             WHERE tenant_id = ? AND runtime_id = ? AND expires_at > ?",
        )
        .bind(tenant_id.as_str())
        .bind(runtime_id.to_string())
        .bind(observed_after.to_rfc3339())
        .fetch_optional(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        row.map(|row| decode(&row.get::<String, _>("record")))
            .transpose()
    }

    async fn list_runtime_capabilities_by_kind(
        &self,
        tenant_id: &TenantId,
        observed_after: DateTime<Utc>,
        kinds: &[orch8_types::continuity::RuntimeKind],
        per_kind_limit: u32,
    ) -> Result<Vec<RuntimeCapabilities>, StorageError> {
        let kind_names = kinds
            .iter()
            .map(|kind| state_name(*kind))
            .collect::<Result<Vec<_>, _>>()?;
        let kind_filter = if kind_names.is_empty() {
            String::new()
        } else {
            format!(
                " AND json_extract(record, '$.kind') IN ({})",
                vec!["?"; kind_names.len()].join(",")
            )
        };
        let sql = format!(
            "SELECT record FROM (
               SELECT record, row_number() OVER (
                        PARTITION BY json_extract(record, '$.kind') ORDER BY observed_at DESC) AS rn
               FROM runtime_capabilities
               WHERE tenant_id = ? AND expires_at > ?{kind_filter}
             ) WHERE rn <= ?"
        );
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(tenant_id.as_str())
            .bind(observed_after.to_rfc3339());
        for name in &kind_names {
            query = query.bind(name.as_str());
        }
        let rows = query
            .bind(i64::from(per_kind_limit.min(1_000)))
            .fetch_all(&self.pool)
            .await
            .map_err(|error| StorageError::Query(error.to_string()))?;
        rows.into_iter()
            .map(|row| decode(&row.get::<String, _>("record")))
            .collect()
    }

    async fn prune_expired_runtime_capabilities(
        &self,
        expired_before: DateTime<Utc>,
        limit: u32,
    ) -> Result<u64, StorageError> {
        let result = sqlx::query(
            "DELETE FROM runtime_capabilities WHERE rowid IN (
               SELECT rowid FROM runtime_capabilities WHERE expires_at < ? LIMIT ?)",
        )
        .bind(expired_before.to_rfc3339())
        .bind(i64::from(limit))
        .execute(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        Ok(result.rows_affected())
    }

    async fn create_effect_receipt(&self, receipt: &EffectReceipt) -> Result<(), StorageError> {
        insert_receipt_on(&self.pool, receipt).await
    }

    async fn ensure_effect_receipt(
        &self,
        receipt: &EffectReceipt,
    ) -> Result<EffectReceipt, StorageError> {
        sqlx::query(
            "INSERT OR IGNORE INTO effect_receipts
             (id, continuity_id, tenant_id, instance_id, state, record, created_at, updated_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(receipt.id.to_string())
        .bind(receipt.continuity_id.to_string())
        .bind(receipt.tenant_id.as_str())
        .bind(receipt.instance_id.to_string())
        .bind(state_name(receipt.state)?)
        .bind(encode(receipt)?)
        .bind(receipt.created_at.to_rfc3339())
        .bind(receipt.updated_at.to_rfc3339())
        .execute(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        self.get_effect_receipt(&receipt.tenant_id, receipt.id)
            .await?
            .ok_or_else(|| StorageError::Query("ensured effect receipt disappeared".into()))
    }

    async fn ensure_effect_attempt(
        &self,
        candidate: &EffectReceipt,
        legacy_id: EffectId,
    ) -> Result<EffectReceipt, StorageError> {
        super::effect_attempt::ensure(self, candidate, legacy_id).await
    }

    async fn find_unresolved_effect_receipt(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
        instance_id: InstanceId,
        block_id: &orch8_types::ids::BlockId,
        attempt: u32,
    ) -> Result<Option<EffectReceipt>, StorageError> {
        let row = sqlx::query(
            "SELECT record FROM effect_receipts e WHERE tenant_id=?1 AND continuity_id=?2
               AND state IN ('dispatched','unknown') AND (
                 (instance_id=?3 AND json_extract(record,'$.block_id')=?4 AND json_extract(record,'$.attempt')=?5
                  AND NOT EXISTS(SELECT 1 FROM effect_block_resets r WHERE r.tenant_id=e.tenant_id AND r.instance_id=?3 AND r.block_id=?4))
                 OR id IN (SELECT b.effect_id FROM effect_attempt_bindings b JOIN continuity_executions c ON c.tenant_id=b.tenant_id AND c.continuity_id=b.continuity_id AND c.epoch=b.epoch
                  WHERE b.tenant_id=?1 AND b.continuity_id=?2 AND b.instance_id=?3 AND b.block_id=?4 AND b.attempt=?5))
             ORDER BY created_at DESC,id DESC LIMIT 1",
        )
        .bind(tenant_id.as_str())
        .bind(continuity_id.to_string())
        .bind(instance_id.to_string())
        .bind(block_id.as_str())
        .bind(i64::from(attempt))
        .fetch_optional(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        row.map(|row| decode(&row.get::<String, _>("record")))
            .transpose()
    }

    async fn retire_effect_attempts_for_blocks(
        &self,
        tenant_id: &TenantId,
        instance_id: InstanceId,
        block_ids: &[orch8_types::ids::BlockId],
    ) -> Result<u64, StorageError> {
        let mut tx = super::helpers::begin_immediate(&self.pool).await?;
        let count =
            super::effect_attempt::retire_on(&mut tx, tenant_id, instance_id, block_ids, false)
                .await?;
        tx.commit().await?;
        Ok(count)
    }
    async fn retire_effect_attempts_for_blocks_claimed(
        &self,
        tenant_id: &TenantId,
        instance_id: InstanceId,
        block_ids: &[orch8_types::ids::BlockId],
        claim_token: DateTime<Utc>,
    ) -> Result<Option<u64>, StorageError> {
        super::claimed_writes::retire_effect_attempts(
            self,
            tenant_id,
            instance_id,
            block_ids,
            claim_token,
        )
        .await
    }

    async fn retire_composite_retry_effects(
        &self,
        tenant_id: &TenantId,
        instance_id: InstanceId,
        block_ids: &[orch8_types::ids::BlockId],
        token: DateTime<Utc>,
    ) -> Result<crate::ClaimedRead<Option<EffectReceipt>>, StorageError> {
        super::claimed_writes::retire_composite_retry_effects(
            self,
            tenant_id,
            instance_id,
            block_ids,
            token,
        )
        .await
    }

    async fn delete_effect_receipts_for_blocks(
        &self,
        tenant_id: &TenantId,
        instance_id: InstanceId,
        block_ids: &[orch8_types::ids::BlockId],
    ) -> Result<u64, StorageError> {
        let mut conn = self.pool.acquire().await?;
        delete_receipts_for_blocks_on(&mut conn, tenant_id, instance_id, block_ids).await
    }

    async fn delete_effect_receipts_for_blocks_claimed(
        &self,
        tenant_id: &TenantId,
        instance_id: InstanceId,
        block_ids: &[orch8_types::ids::BlockId],
        claim_token: DateTime<Utc>,
    ) -> Result<Option<u64>, StorageError> {
        super::claimed_writes::delete_receipts(self, tenant_id, instance_id, block_ids, claim_token)
            .await
    }

    async fn get_effect_receipt(
        &self,
        tenant_id: &TenantId,
        id: EffectId,
    ) -> Result<Option<EffectReceipt>, StorageError> {
        let row = sqlx::query("SELECT record FROM effect_receipts WHERE tenant_id = ? AND id = ?")
            .bind(tenant_id.as_str())
            .bind(id.to_string())
            .fetch_optional(&self.pool)
            .await
            .map_err(|error| StorageError::Query(error.to_string()))?;
        row.map(|row| decode(&row.get::<String, _>("record")))
            .transpose()
    }

    async fn cas_effect_receipt(
        &self,
        tenant_id: &TenantId,
        id: EffectId,
        expected_state: EffectState,
        next: &EffectReceipt,
    ) -> Result<bool, StorageError> {
        let result = sqlx::query(
            "UPDATE effect_receipts SET state = ?, record = ?, updated_at = ?
             WHERE tenant_id = ? AND id = ? AND state = ?",
        )
        .bind(state_name(next.state)?)
        .bind(encode(next)?)
        .bind(next.updated_at.to_rfc3339())
        .bind(tenant_id.as_str())
        .bind(id.to_string())
        .bind(state_name(expected_state)?)
        .execute(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        Ok(result.rows_affected() == 1)
    }

    async fn resolve_effect_with_provenance(
        &self,
        expected: &EffectReceipt,
        next: &EffectReceipt,
        entry: &ProvenanceEntry,
    ) -> Result<crate::effect_resolution::EffectResolutionCommit, StorageError> {
        super::effect_resolution::resolve(self, expected, next, entry).await
    }

    async fn dispatch_effect_receipt_owned(
        &self,
        tenant_id: &TenantId,
        next: &EffectReceipt,
        fence: &crate::EffectDispatchFence,
        at_most_once: bool,
    ) -> Result<EffectDispatchOutcome, StorageError> {
        super::effect_dispatch::owned(self, tenant_id, next, fence, at_most_once).await
    }

    async fn dispatch_effect_receipt_at_most_once(
        &self,
        tenant_id: &TenantId,
        next: &EffectReceipt,
    ) -> Result<EffectDispatchOutcome, StorageError> {
        if next.state != EffectState::Dispatched {
            return Err(StorageError::Query(
                "guarded effect dispatch requires a dispatched receipt".into(),
            ));
        }
        let mut conn = super::helpers::begin_immediate(&self.pool).await?;
        let operation = async {
            let rows = sqlx::query(
                "SELECT record FROM effect_receipts
                 WHERE tenant_id = ? AND continuity_id = ?
                   AND (id = ? OR (
                     json_extract(record, '$.kind') = ?
                     AND json_extract(record, '$.destination_fingerprint') = ?
                     AND json_extract(record, '$.request_sha256') = ?
                   ))
                 ORDER BY created_at, id",
            )
            .bind(tenant_id.as_str())
            .bind(next.continuity_id.to_string())
            .bind(next.id.to_string())
            .bind(state_name(next.kind)?)
            .bind(&next.destination_fingerprint)
            .bind(&next.request_sha256)
            .fetch_all(&mut *conn)
            .await
            .map_err(|error| StorageError::Query(error.to_string()))?;
            let receipts = rows
                .into_iter()
                .map(|row| decode::<EffectReceipt>(&row.get::<String, _>("record")))
                .collect::<Result<Vec<_>, _>>()?;
            let current = receipts.iter().find(|receipt| receipt.id == next.id);
            if current.is_none_or(|receipt| receipt.state != EffectState::Prepared) {
                return Ok(EffectDispatchOutcome::Stale);
            }
            let duplicate = receipts.iter().any(|receipt| {
                receipt.id != next.id
                    && receipt.kind == next.kind
                    && receipt.destination_fingerprint == next.destination_fingerprint
                    && receipt.request_sha256 == next.request_sha256
                    && !matches!(
                        receipt.state,
                        EffectState::Abandoned | EffectState::Compensated
                    )
                    && (matches!(
                        receipt.state,
                        EffectState::Dispatched
                            | EffectState::Committed
                            | EffectState::Unknown
                            | EffectState::Verified
                    ) || (receipt.created_at, receipt.id) < (next.created_at, next.id))
            });
            if duplicate {
                return Ok(EffectDispatchOutcome::Duplicate);
            }
            let updated = sqlx::query(
                "UPDATE effect_receipts SET state = ?, record = ?, updated_at = ?
                 WHERE tenant_id = ? AND id = ? AND state = ?",
            )
            .bind(state_name(next.state)?)
            .bind(encode(next)?)
            .bind(next.updated_at.to_rfc3339())
            .bind(tenant_id.as_str())
            .bind(next.id.to_string())
            .bind(state_name(EffectState::Prepared)?)
            .execute(&mut *conn)
            .await
            .map_err(|error| StorageError::Query(error.to_string()))?;
            Ok(if updated.rows_affected() == 1 {
                EffectDispatchOutcome::Dispatched
            } else {
                EffectDispatchOutcome::Stale
            })
        }
        .await;
        match operation {
            Ok(EffectDispatchOutcome::Dispatched) => {
                conn.commit()
                    .await
                    .map_err(|error| StorageError::Query(error.to_string()))?;
                Ok(EffectDispatchOutcome::Dispatched)
            }
            Ok(outcome) => {
                conn.rollback()
                    .await
                    .map_err(|error| StorageError::Query(error.to_string()))?;
                Ok(outcome)
            }
            Err(error) => {
                let _ = conn.rollback().await;
                Err(error)
            }
        }
    }

    async fn list_effect_receipts(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
        limit: u32,
    ) -> Result<Vec<EffectReceipt>, StorageError> {
        let rows = sqlx::query(
            "SELECT record FROM effect_receipts WHERE tenant_id = ? AND continuity_id = ?
             ORDER BY created_at, id LIMIT ?",
        )
        .bind(tenant_id.as_str())
        .bind(continuity_id.to_string())
        .bind(i64::from(limit.min(10_000)))
        .fetch_all(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        rows.into_iter()
            .map(|row| decode(&row.get::<String, _>("record")))
            .collect()
    }

    async fn list_unknown_effect_receipts(
        &self,
        tenant_id: &TenantId,
        limit: u32,
        after: Option<(DateTime<Utc>, EffectId)>,
    ) -> Result<Vec<EffectReceipt>, StorageError> {
        let mut query = sqlx::QueryBuilder::<sqlx::Sqlite>::new(
            "SELECT record FROM effect_receipts WHERE state = 'unknown' AND tenant_id = ",
        );
        query.push_bind(tenant_id.as_str());
        if let Some((timestamp, id)) = after {
            query
                .push(" AND (updated_at, id) > (")
                .push_bind(timestamp.to_rfc3339())
                .push(", ")
                .push_bind(id.to_string())
                .push(")");
        }
        query
            .push(" ORDER BY updated_at, id LIMIT ")
            .push_bind(i64::from(limit.min(101)));
        let rows = query
            .build()
            .fetch_all(&self.pool)
            .await
            .map_err(|error| StorageError::Query(error.to_string()))?;
        rows.into_iter()
            .map(|row| decode(&row.get::<String, _>("record")))
            .collect()
    }

    async fn collect_compensation_effects(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
    ) -> Result<Vec<crate::CompensationEffect>, StorageError> {
        super::effect_receipts::compensation(self, tenant_id, continuity_id).await
    }

    async fn summarize_effect_receipts(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
    ) -> Result<crate::EffectLedgerStatus, StorageError> {
        super::effect_receipts::status(self, tenant_id, continuity_id).await
    }

    async fn audit_effect_at_most_once(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
        kind: orch8_types::continuity::EffectKind,
        candidate: Option<&EffectReceipt>,
    ) -> Result<crate::EffectAtMostOnceAudit, StorageError> {
        super::effect_receipts::audit(self, tenant_id, continuity_id, kind, candidate).await
    }

    async fn page_effect_receipts(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
        after: Option<&crate::EffectReceiptCursor>,
        limit: u32,
    ) -> Result<crate::EffectReceiptPage, StorageError> {
        super::effect_receipts::page(self, tenant_id, continuity_id, after, limit).await
    }

    async fn export_effect_attempts(
        &self,
        owner: &ContinuityExecution,
    ) -> Result<
        (
            Vec<orch8_types::continuity::CapsuleEffectBinding>,
            Vec<orch8_types::ids::BlockId>,
        ),
        StorageError,
    > {
        super::portable_effects::attempts(self, owner).await
    }
    async fn load_effect_guards(
        &self,
        tenant: &TenantId,
        continuity: ContinuityId,
        sequence: orch8_types::ids::SequenceId,
        version: i32,
        kind: Option<orch8_types::continuity::EffectKind>,
    ) -> Result<Vec<orch8_types::continuity_advanced::WorkflowInvariant>, StorageError> {
        super::portable_effects::guards(self, tenant, continuity, sequence, version, kind).await
    }

    async fn append_provenance(&self, entry: &ProvenanceEntry) -> Result<(), StorageError> {
        sqlx::query(
            "INSERT INTO provenance_entries
             (id, continuity_id, tenant_id, epoch, entry_sha256, previous_sha256, record, created_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(entry.id.to_string())
        .bind(entry.continuity_id.to_string())
        .bind(entry.tenant_id.as_str())
        .bind(to_i64(entry.epoch.get(), "provenance epoch")?)
        .bind(&entry.entry_sha256)
        .bind(&entry.previous_sha256)
        .bind(encode(entry)?)
        .bind(entry.created_at.to_rfc3339())
        .execute(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        Ok(())
    }

    async fn commit_residency_evaluation(
        &self,
        record: &RecordedResidencyEvaluation,
    ) -> Result<bool, StorageError> {
        let entry = &record.provenance;
        let result = sqlx::query(
            "INSERT INTO provenance_entries
             (id, continuity_id, tenant_id, epoch, entry_sha256, previous_sha256, record, created_at)
             SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8
             FROM continuity_executions
             WHERE continuity_id = ?2 AND tenant_id = ?3 AND epoch = ?4 AND owner_runtime_id = ?9
             ON CONFLICT DO NOTHING",
        )
        .bind(entry.id.to_string())
        .bind(entry.continuity_id.to_string())
        .bind(entry.tenant_id.as_str())
        .bind(to_i64(entry.epoch.get(), "provenance epoch")?)
        .bind(&entry.entry_sha256)
        .bind(&entry.previous_sha256)
        .bind(encode(record)?)
        .bind(entry.created_at.to_rfc3339())
        .bind(record.residency_evaluation.source_runtime_id.to_string())
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    async fn get_residency_evaluation(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
        evaluation_id: uuid::Uuid,
    ) -> Result<Option<RecordedResidencyEvaluation>, StorageError> {
        let row = sqlx::query(
            "SELECT record FROM provenance_entries WHERE tenant_id = ? AND continuity_id = ? AND id = ?
             AND json_type(record, '$.residency_evaluation') = 'object'",
        )
        .bind(tenant_id.as_str())
        .bind(continuity_id.to_string())
        .bind(evaluation_id.to_string())
        .fetch_optional(&self.pool)
        .await?;
        row.map(|row| decode(row.get("record"))).transpose()
    }

    async fn list_residency_evaluations(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
        before: Option<uuid::Uuid>,
        limit: u32,
    ) -> Result<Vec<ResidencyEvaluationSummary>, StorageError> {
        let cursor_filter = if before.is_some() {
            "AND (created_at, id) < (
                SELECT created_at, id FROM provenance_entries
                WHERE tenant_id = ?1 AND continuity_id = ?2 AND id = ?3
                  AND json_type(record, '$.residency_evaluation') = 'object'
             )"
        } else {
            "AND ?3 IS NULL"
        };
        let query = format!(
            "SELECT json_object(
                 'id', id, 'tenant_id', tenant_id, 'continuity_id', continuity_id,
                 'epoch', epoch, 'created_at', created_at,
                 'destination_runtime_id', json_extract(record, '$.residency_evaluation.destination_runtime_id'),
                 'classification', json_extract(record, '$.residency_evaluation.evidence.classification'),
                 'operation', json_extract(record, '$.residency_evaluation.evidence.operation'),
                 'outcome', json_extract(record, '$.residency_evaluation.evidence.outcome')
             ) AS summary
             FROM provenance_entries
             WHERE tenant_id = ?1 AND continuity_id = ?2 AND json_type(record, '$.residency_evaluation') = 'object'
             {cursor_filter}
             ORDER BY created_at DESC, id DESC LIMIT ?4"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(tenant_id.as_str())
            .bind(continuity_id.to_string())
            .bind(before.map(|id| id.to_string()))
            .bind(i64::from(limit))
            .fetch_all(&self.pool)
            .await?;
        rows.into_iter()
            .map(|row| decode(&row.try_get::<String, _>("summary")?))
            .collect()
    }

    async fn get_provenance_head(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
    ) -> Result<Option<ProvenanceEntry>, StorageError> {
        let row = sqlx::query(
            "SELECT head.record FROM provenance_entries head
             WHERE head.tenant_id = ? AND head.continuity_id = ?
               AND NOT EXISTS (
                   SELECT 1 FROM provenance_entries child
                   WHERE child.tenant_id = head.tenant_id
                     AND child.continuity_id = head.continuity_id
                     AND child.previous_sha256 = head.entry_sha256
               )
             LIMIT 1",
        )
        .bind(tenant_id.as_str())
        .bind(continuity_id.to_string())
        .fetch_optional(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        row.map(|row| decode(row.get("record"))).transpose()
    }

    async fn get_provenance_entry(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
        entry_id: uuid::Uuid,
    ) -> Result<Option<ProvenanceEntry>, StorageError> {
        let record = sqlx::query_scalar::<_, String>(
            "SELECT record FROM provenance_entries WHERE tenant_id = ? AND continuity_id = ? AND id = ?",
        )
        .bind(tenant_id.as_str())
        .bind(continuity_id.to_string())
        .bind(entry_id.to_string())
        .fetch_optional(&self.pool)
        .await?;
        record.map(|record| decode(&record)).transpose()
    }

    async fn list_provenance(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
        limit: u32,
    ) -> Result<Vec<ProvenanceEntry>, StorageError> {
        let rows = sqlx::query(
            "WITH RECURSIVE chain(record, entry_sha256, depth) AS (
                 SELECT record, entry_sha256, 0
                 FROM provenance_entries
                 WHERE tenant_id = ? AND continuity_id = ? AND previous_sha256 IS NULL
                 UNION ALL
                 SELECT child.record, child.entry_sha256, chain.depth + 1
                 FROM provenance_entries child
                 JOIN chain ON child.previous_sha256 = chain.entry_sha256
                 WHERE child.tenant_id = ? AND child.continuity_id = ?
             )
             SELECT record FROM chain ORDER BY depth LIMIT ?",
        )
        .bind(tenant_id.as_str())
        .bind(continuity_id.to_string())
        .bind(tenant_id.as_str())
        .bind(continuity_id.to_string())
        .bind(i64::from(limit.min(10_000)))
        .fetch_all(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        rows.into_iter()
            .map(|row| decode(&row.get::<String, _>("record")))
            .collect()
    }

    async fn commit_federation_signature(
        &self,
        record: &orch8_types::continuity_advanced::RecordedFederationSignature,
    ) -> Result<bool, StorageError> {
        let entry = &record.provenance;
        let result = sqlx::query(
            "INSERT INTO provenance_entries
             (id, continuity_id, tenant_id, epoch, entry_sha256, previous_sha256, record, created_at)
             SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8
             FROM continuity_executions
             WHERE continuity_id = ?2 AND tenant_id = ?3 AND epoch = ?4
             ON CONFLICT DO NOTHING",
        )
        .bind(entry.id.to_string())
        .bind(entry.continuity_id.to_string())
        .bind(entry.tenant_id.as_str())
        .bind(to_i64(entry.epoch.get(), "provenance epoch")?)
        .bind(&entry.entry_sha256)
        .bind(&entry.previous_sha256)
        .bind(encode(record)?)
        .bind(entry.created_at.to_rfc3339())
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    async fn get_federation_signature(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
        receipt_id: uuid::Uuid,
    ) -> Result<Option<orch8_types::continuity_advanced::RecordedFederationSignature>, StorageError>
    {
        let row = sqlx::query(
            "SELECT record FROM provenance_entries WHERE tenant_id = ? AND continuity_id = ? AND id = ?
             AND json_type(record, '$.federation_signature') = 'object'",
        )
        .bind(tenant_id.as_str())
        .bind(continuity_id.to_string())
        .bind(receipt_id.to_string())
        .fetch_optional(&self.pool)
        .await?;
        row.map(|row| decode(row.get("record"))).transpose()
    }

    async fn commit_federation_acceptance(
        &self,
        record: &orch8_types::continuity_advanced::RecordedFederationAcceptance,
        replay_until: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        let entry = &record.provenance;
        let evidence = &record.federation_acceptance;
        let epoch = to_i64(entry.epoch.get(), "federation epoch")?;
        let mut transaction = self.pool.begin().await?;
        sqlx::query(
            "DELETE FROM federation_receipts WHERE rowid IN (
                 SELECT rowid FROM federation_receipts WHERE expires_at <= ? LIMIT 100
             )",
        )
        .bind(entry.created_at.to_rfc3339())
        .execute(&mut *transaction)
        .await?;
        let reservation = sqlx::query(
            "INSERT INTO federation_receipts
             (tenant_id, peer_id, message_id, continuity_id, epoch, envelope_sha256,
              accepted_at, expires_at, record)
             SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9
             FROM continuity_executions WHERE tenant_id = ?1 AND continuity_id = ?4 AND epoch = ?5
             ON CONFLICT (tenant_id, peer_id, message_id) DO NOTHING",
        )
        .bind(entry.tenant_id.as_str())
        .bind(evidence.peer_id.to_string())
        .bind(evidence.message_id.to_string())
        .bind(entry.continuity_id.to_string())
        .bind(epoch)
        .bind(&evidence.envelope_sha256)
        .bind(entry.created_at.to_rfc3339())
        .bind(replay_until.to_rfc3339())
        .bind(encode(evidence)?)
        .execute(&mut *transaction)
        .await?;
        if reservation.rows_affected() != 1 {
            transaction.rollback().await?;
            return Ok(false);
        }
        let appended = sqlx::query("INSERT INTO provenance_entries
             (id, continuity_id, tenant_id, epoch, entry_sha256, previous_sha256, record, created_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?)
             ON CONFLICT DO NOTHING")
        .bind(entry.id.to_string())
        .bind(entry.continuity_id.to_string())
        .bind(entry.tenant_id.as_str())
        .bind(epoch)
        .bind(&entry.entry_sha256)
        .bind(&entry.previous_sha256)
        .bind(encode(record)?)
        .bind(entry.created_at.to_rfc3339())
        .execute(&mut *transaction)
        .await?;
        if appended.rows_affected() != 1 {
            transaction.rollback().await?;
            return Ok(false);
        }
        transaction.commit().await?;
        Ok(true)
    }

    async fn get_federation_acceptance(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
        receipt_id: uuid::Uuid,
    ) -> Result<Option<orch8_types::continuity_advanced::RecordedFederationAcceptance>, StorageError>
    {
        let row = sqlx::query(
            "SELECT record FROM provenance_entries
             WHERE tenant_id = ? AND continuity_id = ? AND id = ?
               AND json_type(record, '$.federation_acceptance') = 'object'",
        )
        .bind(tenant_id.as_str())
        .bind(continuity_id.to_string())
        .bind(receipt_id.to_string())
        .fetch_optional(&self.pool)
        .await?;
        row.map(|row| decode(&row.try_get::<String, _>("record")?))
            .transpose()
    }

    async fn accept_federation_message(
        &self,
        envelope: &FederationEnvelope,
        envelope_sha256: &str,
        accepted_at: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        // Bound the opportunistic cleanup so a backlog of expired receipts
        // can't make a single ingest scan/delete arbitrarily many rows (the
        // index on expires_at keeps each pass cheap; stragglers are cleaned
        // by subsequent messages).
        sqlx::query(
            "DELETE FROM federation_receipts WHERE rowid IN (
                 SELECT rowid FROM federation_receipts WHERE expires_at <= ? LIMIT 100
             )",
        )
        .bind(accepted_at.to_rfc3339())
        .execute(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        let result = sqlx::query(
            "INSERT OR IGNORE INTO federation_receipts
             (tenant_id, peer_id, message_id, continuity_id, epoch, envelope_sha256,
              accepted_at, expires_at, record)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(envelope.tenant_id.as_str())
        .bind(envelope.peer_id.to_string())
        .bind(envelope.id.to_string())
        .bind(envelope.continuity_id.to_string())
        .bind(to_i64(envelope.epoch.get(), "federation epoch")?)
        .bind(envelope_sha256)
        .bind(accepted_at.to_rfc3339())
        .bind(envelope.expires_at.to_rfc3339())
        .bind(encode(envelope)?)
        .execute(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        Ok(result.rows_affected() == 1)
    }

    async fn upsert_federation_peer(
        &self,
        peer: &orch8_types::federation::FederationPeerRecord,
    ) -> Result<(), StorageError> {
        super::federation::upsert_peer(self, peer).await
    }

    async fn get_federation_peer(
        &self,
        tenant_id: &TenantId,
        peer_id: orch8_types::continuity_advanced::FederationPeerId,
    ) -> Result<Option<orch8_types::federation::FederationPeerRecord>, StorageError> {
        super::federation::get_peer(self, tenant_id, peer_id).await
    }

    async fn list_federation_peers(
        &self,
        tenant_id: &TenantId,
    ) -> Result<Vec<orch8_types::federation::FederationPeerRecord>, StorageError> {
        super::federation::list_peers(self, tenant_id).await
    }

    async fn delete_federation_peer(
        &self,
        tenant_id: &TenantId,
        peer_id: orch8_types::continuity_advanced::FederationPeerId,
    ) -> Result<bool, StorageError> {
        super::federation::delete_peer(self, tenant_id, peer_id).await
    }

    async fn create_federation_call(
        &self,
        call: &orch8_types::federation::FederationCall,
    ) -> Result<bool, StorageError> {
        super::federation::create_call(self, call).await
    }

    async fn create_federation_call_claimed(
        &self,
        call: &orch8_types::federation::FederationCall,
        claim_token: DateTime<Utc>,
    ) -> Result<Option<bool>, StorageError> {
        super::claimed_writes::federation_call(self, call, claim_token).await
    }

    async fn get_federation_call(
        &self,
        tenant_id: &TenantId,
        call_id: uuid::Uuid,
    ) -> Result<Option<orch8_types::federation::FederationCall>, StorageError> {
        super::federation::get_call(self, tenant_id, call_id).await
    }

    async fn list_federation_call_locators(
        &self,
        tenant_id: &TenantId,
        instance_id: InstanceId,
        block_id: Option<&BlockId>,
        after: Option<uuid::Uuid>,
        limit: u32,
    ) -> Result<Vec<orch8_types::federation::FederationCallLocator>, StorageError> {
        super::federation::list_call_locators(self, tenant_id, instance_id, block_id, after, limit)
            .await
    }

    async fn cas_federation_call(
        &self,
        expected_version: u64,
        next: &orch8_types::federation::FederationCall,
    ) -> Result<bool, StorageError> {
        super::federation::cas_call(self, expected_version, next).await
    }

    async fn list_due_federation_calls(
        &self,
        now: DateTime<Utc>,
        limit: u32,
    ) -> Result<Vec<orch8_types::federation::FederationCall>, StorageError> {
        super::federation::list_due_calls(self, now, limit).await
    }

    async fn get_region_fence(
        &self,
    ) -> Result<Option<orch8_types::federation::RegionFence>, StorageError> {
        super::federation::get_fence(self).await
    }

    async fn advance_region_fence(
        &self,
        expected_epoch: Option<u64>,
        next: &orch8_types::federation::RegionFence,
    ) -> Result<bool, StorageError> {
        super::federation::advance_fence(self, expected_epoch, next).await
    }

    async fn save_incident_reproduction(
        &self,
        reproduction: &DlqIncidentReproduction,
    ) -> Result<(), StorageError> {
        sqlx::query(
            "INSERT INTO incident_reproductions
             (id, tenant_id, fingerprint, record, created_at)
             VALUES (?, ?, ?, ?, ?)",
        )
        .bind(reproduction.id.to_string())
        .bind(reproduction.tenant_id.as_str())
        .bind(&reproduction.fingerprint)
        .bind(encode(reproduction)?)
        .bind(reproduction.created_at.to_rfc3339())
        .execute(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        Ok(())
    }

    async fn list_incident_reproductions(
        &self,
        tenant_id: &TenantId,
        fingerprint: &str,
        limit: u32,
    ) -> Result<Vec<DlqIncidentReproduction>, StorageError> {
        let rows = sqlx::query(
            "SELECT record FROM incident_reproductions
             WHERE tenant_id = ? AND fingerprint = ?
             ORDER BY created_at DESC, id DESC LIMIT ?",
        )
        .bind(tenant_id.as_str())
        .bind(fingerprint)
        .bind(i64::from(limit.min(1_000)))
        .fetch_all(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        rows.into_iter()
            .map(|row| decode(&row.get::<String, _>("record")))
            .collect()
    }

    async fn list_incident_reproductions_after(
        &self,
        tenant_id: &TenantId,
        fingerprint: &str,
        after: orch8_types::continuity_advanced::IncidentCaseId,
        limit: u32,
    ) -> Result<Vec<DlqIncidentReproduction>, StorageError> {
        let rows = sqlx::query(
            "SELECT record FROM incident_reproductions
             WHERE tenant_id = ? AND fingerprint = ?
               AND (created_at, id) < (SELECT created_at, id FROM incident_reproductions
                                       WHERE tenant_id = ? AND fingerprint = ? AND id = ?)
             ORDER BY created_at DESC, id DESC LIMIT ?",
        )
        .bind(tenant_id.as_str())
        .bind(fingerprint)
        .bind(tenant_id.as_str())
        .bind(fingerprint)
        .bind(after.to_string())
        .bind(i64::from(limit.min(1_000)))
        .fetch_all(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        rows.into_iter()
            .map(|row| decode(&row.get::<String, _>("record")))
            .collect()
    }

    async fn get_incident_reproduction(
        &self,
        tenant_id: &TenantId,
        fingerprint: &str,
        id: orch8_types::continuity_advanced::IncidentCaseId,
    ) -> Result<Option<DlqIncidentReproduction>, StorageError> {
        let row = sqlx::query(
            "SELECT record FROM incident_reproductions
             WHERE tenant_id = ? AND fingerprint = ? AND id = ?",
        )
        .bind(tenant_id.as_str())
        .bind(fingerprint)
        .bind(id.to_string())
        .fetch_optional(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        row.map(|row| decode(&row.get::<String, _>("record")))
            .transpose()
    }

    async fn create_continuation_grant(
        &self,
        grant: &ContinuationGrant,
    ) -> Result<(), StorageError> {
        sqlx::query(
            "INSERT INTO continuation_grants
             (id, tenant_id, continuity_id, state, nonce_sha256, expires_at, consumed_at, record)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(grant.id.to_string())
        .bind(grant.tenant_id.as_str())
        .bind(grant.continuity_id.to_string())
        .bind(state_name(grant.state)?)
        .bind(&grant.nonce_sha256)
        .bind(grant.expires_at.to_rfc3339())
        .bind(grant.consumed_at.map(|value| value.to_rfc3339()))
        .bind(encode(grant)?)
        .execute(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        Ok(())
    }

    async fn get_continuation_grant(
        &self,
        tenant_id: &TenantId,
        id: ContinuationGrantId,
    ) -> Result<Option<ContinuationGrant>, StorageError> {
        let row =
            sqlx::query("SELECT record FROM continuation_grants WHERE tenant_id = ? AND id = ?")
                .bind(tenant_id.as_str())
                .bind(id.to_string())
                .fetch_optional(&self.pool)
                .await
                .map_err(|error| StorageError::Query(error.to_string()))?;
        row.map(|row| decode(&row.get::<String, _>("record")))
            .transpose()
    }

    async fn consume_continuation_grant(
        &self,
        tenant_id: &TenantId,
        id: ContinuationGrantId,
        nonce_sha256: &str,
        now: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        let now = now.to_rfc3339();
        let result = sqlx::query(
            "UPDATE continuation_grants
             SET state = 'consumed', consumed_at = ?,
                 record = json_set(record, '$.state', 'consumed', '$.consumed_at', ?)
             WHERE tenant_id = ? AND id = ? AND nonce_sha256 = ?
               AND state = 'active' AND expires_at > ?",
        )
        .bind(&now)
        .bind(&now)
        .bind(tenant_id.as_str())
        .bind(id.to_string())
        .bind(nonce_sha256)
        .bind(&now)
        .execute(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        Ok(result.rows_affected() == 1)
    }

    async fn cas_continuation_grant_state(
        &self,
        tenant_id: &TenantId,
        id: ContinuationGrantId,
        expected: ContinuationGrantState,
        next: &ContinuationGrant,
    ) -> Result<bool, StorageError> {
        let result = sqlx::query(
            "UPDATE continuation_grants SET state = ?, consumed_at = ?, record = ?
             WHERE tenant_id = ? AND id = ? AND state = ?",
        )
        .bind(state_name(next.state)?)
        .bind(next.consumed_at.map(|value| value.to_rfc3339()))
        .bind(encode(next)?)
        .bind(tenant_id.as_str())
        .bind(id.to_string())
        .bind(state_name(expected)?)
        .execute(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        Ok(result.rows_affected() == 1)
    }

    async fn save_placement_decision(
        &self,
        decision: &PlacementDecision,
    ) -> Result<(), StorageError> {
        sqlx::query(
            "INSERT INTO placement_decisions
             (id, tenant_id, continuity_id, epoch, selected_runtime_id, record, created_at)
             VALUES (?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(decision.id.to_string())
        .bind(decision.tenant_id.as_str())
        .bind(decision.continuity_id.to_string())
        .bind(to_i64(decision.epoch.get(), "placement epoch")?)
        .bind(decision.selected_runtime_id.map(|value| value.to_string()))
        .bind(encode(decision)?)
        .bind(decision.created_at.to_rfc3339())
        .execute(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        Ok(())
    }

    async fn get_placement_decision(
        &self,
        tenant_id: &TenantId,
        id: PlacementDecisionId,
    ) -> Result<Option<PlacementDecision>, StorageError> {
        let row =
            sqlx::query("SELECT record FROM placement_decisions WHERE tenant_id = ? AND id = ?")
                .bind(tenant_id.as_str())
                .bind(id.to_string())
                .fetch_optional(&self.pool)
                .await
                .map_err(|error| StorageError::Query(error.to_string()))?;
        row.map(|row| decode(&row.get::<String, _>("record")))
            .transpose()
    }

    async fn create_continuity_stream(
        &self,
        stream: &ContinuityStream,
    ) -> Result<(), StorageError> {
        sqlx::query(
            "INSERT INTO continuity_streams
             (stream_id, tenant_id, continuity_id, epoch, created_at, expires_at)
             VALUES (?, ?, ?, ?, ?, ?)",
        )
        .bind(stream.stream_id.to_string())
        .bind(stream.tenant_id.as_str())
        .bind(stream.continuity_id.to_string())
        .bind(to_i64(stream.epoch.get(), "stream epoch")?)
        .bind(stream.created_at.to_rfc3339())
        .bind(stream.expires_at.to_rfc3339())
        .execute(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        Ok(())
    }

    async fn get_continuity_stream(
        &self,
        tenant_id: &TenantId,
        stream_id: StreamId,
    ) -> Result<Option<ContinuityStream>, StorageError> {
        let row = sqlx::query(
            "SELECT continuity_id, epoch, created_at, expires_at FROM continuity_streams
             WHERE tenant_id = ? AND stream_id = ?",
        )
        .bind(tenant_id.as_str())
        .bind(stream_id.to_string())
        .fetch_optional(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        row.map(|row| {
            let epoch: i64 = row.get("epoch");
            let epoch = u64::try_from(epoch)
                .map(ExecutionEpoch::from_u64)
                .map_err(|_| StorageError::Query("stored stream epoch is negative".into()))?;
            let continuity_id = row
                .get::<String, _>("continuity_id")
                .parse::<uuid::Uuid>()
                .map(ContinuityId::from_uuid)
                .map_err(|error| StorageError::Query(error.to_string()))?;
            let created_at = row
                .get::<String, _>("created_at")
                .parse::<DateTime<Utc>>()
                .map_err(|error| StorageError::Query(error.to_string()))?;
            let expires_at = row
                .get::<String, _>("expires_at")
                .parse::<DateTime<Utc>>()
                .map_err(|error| StorageError::Query(error.to_string()))?;
            Ok(ContinuityStream {
                stream_id,
                tenant_id: tenant_id.clone(),
                continuity_id,
                epoch,
                created_at,
                expires_at,
            })
        })
        .transpose()
    }

    async fn append_stream_frame(&self, frame: &StreamFrame) -> Result<bool, StorageError> {
        let mut transaction = self
            .pool
            .begin()
            .await
            .map_err(|error| StorageError::Query(error.to_string()))?;
        let stream = sqlx::query(
            "UPDATE continuity_streams SET next_sequence = next_sequence + 1
             WHERE stream_id = ? AND tenant_id = ? AND continuity_id = ? AND epoch = ?
               AND next_sequence = ? AND expires_at > ? AND expires_at >= ?",
        )
        .bind(frame.stream_id.to_string())
        .bind(frame.tenant_id.as_str())
        .bind(frame.continuity_id.to_string())
        .bind(to_i64(frame.epoch.get(), "stream epoch")?)
        .bind(to_i64(frame.sequence, "stream sequence")?)
        .bind(frame.created_at.to_rfc3339())
        .bind(frame.expires_at.to_rfc3339())
        .execute(&mut *transaction)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        if stream.rows_affected() != 1 {
            transaction
                .rollback()
                .await
                .map_err(|error| StorageError::Query(error.to_string()))?;
            return Ok(false);
        }
        sqlx::query(
            "INSERT INTO continuity_stream_frames
             (stream_id, sequence, tenant_id, continuity_id, epoch, state,
              checkpoint_sha256, record, created_at, expires_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(frame.stream_id.to_string())
        .bind(to_i64(frame.sequence, "stream sequence")?)
        .bind(frame.tenant_id.as_str())
        .bind(frame.continuity_id.to_string())
        .bind(to_i64(frame.epoch.get(), "stream epoch")?)
        .bind(state_name(frame.state)?)
        .bind(&frame.checkpoint_sha256)
        .bind(encode(frame)?)
        .bind(frame.created_at.to_rfc3339())
        .bind(frame.expires_at.to_rfc3339())
        .execute(&mut *transaction)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        transaction
            .commit()
            .await
            .map_err(|error| StorageError::Query(error.to_string()))?;
        Ok(true)
    }

    async fn list_stream_frames(
        &self,
        tenant_id: &TenantId,
        stream_id: StreamId,
        after_sequence: Option<u64>,
        now: DateTime<Utc>,
        limit: u32,
    ) -> Result<Vec<StreamFrame>, StorageError> {
        let after = after_sequence.map_or(-1, |value| i64::try_from(value).unwrap_or(i64::MAX));
        let rows = sqlx::query(
            "SELECT record FROM continuity_stream_frames
             WHERE tenant_id = ? AND stream_id = ? AND sequence > ? AND expires_at > ?
             ORDER BY sequence LIMIT ?",
        )
        .bind(tenant_id.as_str())
        .bind(stream_id.to_string())
        .bind(after)
        .bind(now.to_rfc3339())
        .bind(i64::from(limit.min(10_000)))
        .fetch_all(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        rows.into_iter()
            .map(|row| decode(&row.get::<String, _>("record")))
            .collect()
    }

    async fn retract_stream_frames(
        &self,
        tenant_id: &TenantId,
        stream_id: StreamId,
        epoch: ExecutionEpoch,
        after_sequence: u64,
    ) -> Result<u64, StorageError> {
        let result = sqlx::query(
            "UPDATE continuity_stream_frames
             SET state = 'retracted', record = json_set(record, '$.state', 'retracted')
             WHERE tenant_id = ? AND stream_id = ? AND epoch = ?
               AND sequence > ? AND state = 'committed'",
        )
        .bind(tenant_id.as_str())
        .bind(stream_id.to_string())
        .bind(to_i64(epoch.get(), "stream epoch")?)
        .bind(to_i64(after_sequence, "stream sequence")?)
        .execute(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        Ok(result.rows_affected())
    }

    async fn stage_migration_chunk(
        &self,
        tenant: &TenantId,
        digest: &str,
        index: u32,
        payload: &[u8],
    ) -> Result<bool, StorageError> {
        let mut tx = super::helpers::begin_immediate(&self.pool).await?;
        let now = chrono::Utc::now();
        sqlx::query("DELETE FROM migration_import_chunks WHERE tenant_id=?1 AND expires_at <= ?2")
            .bind(tenant.as_str())
            .bind(ts(now))
            .execute(&mut *tx)
            .await?;
        let index = i64::from(index);
        let (used, exists): (i64, i32) = sqlx::query_as(
            "SELECT COALESCE(SUM(length(payload)),0), COALESCE(MAX(CASE WHEN digest=?2 AND chunk_index=?3 THEN 1 ELSE 0 END),0)
             FROM migration_import_chunks WHERE tenant_id=?1",
        ).bind(tenant.as_str()).bind(digest).bind(index).fetch_one(&mut *tx).await?;
        if exists != 0 {
            tx.commit().await?;
            return Ok(false);
        }
        if used.saturating_add(i64::try_from(payload.len()).unwrap_or(i64::MAX))
            > crate::MAX_MIGRATION_STAGING_BYTES
        {
            return Err(StorageError::QuotaExceeded(
                "migration staging limit reached".into(),
            ));
        }
        let result = sqlx::query(
            "INSERT INTO migration_import_chunks (tenant_id,digest,chunk_index,payload,expires_at)
             VALUES (?1,?2,?3,?4,?5) ON CONFLICT DO NOTHING",
        )
        .bind(tenant.as_str())
        .bind(digest)
        .bind(index)
        .bind(payload)
        .bind(ts(now + chrono::Duration::hours(24)))
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(result.rows_affected() == 1)
    }
    async fn read_migration_chunk(
        &self,
        tenant: &TenantId,
        digest: &str,
        index: u32,
    ) -> Result<Option<Vec<u8>>, StorageError> {
        sqlx::query_scalar(
            "SELECT payload FROM migration_import_chunks WHERE tenant_id=?1 AND digest=?2 AND chunk_index=?3 AND expires_at > ?4",
        ).bind(tenant.as_str()).bind(digest).bind(i64::from(index)).bind(ts(chrono::Utc::now()))
            .fetch_optional(&self.pool).await.map_err(Into::into)
    }

    async fn clear_migration_chunks(
        &self,
        tenant: &TenantId,
        digest: &str,
    ) -> Result<(), StorageError> {
        sqlx::query("DELETE FROM migration_import_chunks WHERE tenant_id=?1 AND digest=?2")
            .bind(tenant.as_str())
            .bind(digest)
            .execute(&self.pool)
            .await?;
        Ok(())
    }
    async fn complete_migration_upload(
        &self,
        receipt: &orch8_types::migration::StagedMigrationImportReceipt,
    ) -> Result<(), StorageError> {
        let mut tx = super::helpers::begin_immediate(&self.pool).await?;
        sqlx::query(
            "INSERT INTO migration_import_receipts (tenant_id,digest,receipt)
             VALUES (?1,?2,?3) ON CONFLICT (tenant_id,digest) DO NOTHING",
        )
        .bind(receipt.tenant_id.as_str())
        .bind(&receipt.digest)
        .bind(encode(receipt)?)
        .execute(&mut *tx)
        .await?;
        sqlx::query("DELETE FROM migration_import_chunks WHERE tenant_id=?1 AND digest=?2")
            .bind(receipt.tenant_id.as_str())
            .bind(&receipt.digest)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn get_migration_upload_receipt(
        &self,
        tenant: &TenantId,
        digest: &str,
    ) -> Result<Option<orch8_types::migration::StagedMigrationImportReceipt>, StorageError> {
        let encoded: Option<String> = sqlx::query_scalar(
            "SELECT receipt FROM migration_import_receipts WHERE tenant_id=?1 AND digest=?2",
        )
        .bind(tenant.as_str())
        .bind(digest)
        .fetch_optional(&self.pool)
        .await?;
        encoded.as_deref().map(decode).transpose()
    }

    async fn save_live_migration(&self, record: &LiveMigrationRecord) -> Result<(), StorageError> {
        let created_at = record.plan.created_at.to_rfc3339();
        sqlx::query(
            "INSERT INTO live_migrations
             (id,tenant_id,continuity_id,state,record,created_at,updated_at)
             VALUES (?,?,?,?,?,?,?)",
        )
        .bind(record.plan.id.to_string())
        .bind(record.plan.tenant_id.as_str())
        .bind(record.plan.continuity_id.to_string())
        .bind(state_name(record.state)?)
        .bind(encode(record)?)
        .bind(&created_at)
        .bind(&created_at)
        .execute(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        Ok(())
    }

    async fn get_live_migration(
        &self,
        tenant_id: &TenantId,
        id: MigrationPlanId,
    ) -> Result<Option<LiveMigrationRecord>, StorageError> {
        let row = sqlx::query("SELECT record FROM live_migrations WHERE tenant_id=? AND id=?")
            .bind(tenant_id.as_str())
            .bind(id.to_string())
            .fetch_optional(&self.pool)
            .await
            .map_err(|error| StorageError::Query(error.to_string()))?;
        row.map(|row| decode(&row.get::<String, _>("record")))
            .transpose()
    }

    async fn list_live_migrations(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
        before: Option<MigrationPlanId>,
        limit: u32,
    ) -> Result<Vec<LiveMigrationSummary>, StorageError> {
        let rows = sqlx::query(
            "SELECT json_extract(record, '$.plan') AS plan, state,
                    json_extract(record, '$.rollback_expires_at') AS expires
             FROM live_migrations
             WHERE tenant_id=?1 AND continuity_id=?2
               AND (?3 IS NULL OR (created_at, id) < (
                 SELECT created_at, id FROM live_migrations
                 WHERE tenant_id=?1 AND continuity_id=?2 AND id=?3
               ))
             ORDER BY created_at DESC, id DESC LIMIT ?4",
        )
        .bind(tenant_id.as_str())
        .bind(continuity_id.to_string())
        .bind(before.map(|id| id.to_string()))
        .bind(i64::from(limit))
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|row| {
                let plan = decode(&row.try_get::<String, _>("plan")?)?;
                let state =
                    serde_json::from_value(serde_json::Value::String(row.try_get("state")?))
                        .map_err(StorageError::Serialization)?;
                let expires = row
                    .try_get::<String, _>("expires")?
                    .parse::<DateTime<Utc>>()
                    .map_err(|error| StorageError::Query(error.to_string()))?;
                Ok(LiveMigrationSummary::from_plan(plan, state, expires))
            })
            .collect()
    }

    async fn cas_live_migration(
        &self,
        tenant_id: &TenantId,
        expected: &LiveMigrationRecord,
        next: &LiveMigrationRecord,
    ) -> Result<bool, StorageError> {
        let updated_at = next
            .rolled_back_at
            .or(next.applied_at)
            .unwrap_or(next.plan.created_at)
            .to_rfc3339();
        let result = sqlx::query(
            "UPDATE live_migrations SET state=?, record=?, updated_at=?
             WHERE tenant_id=? AND id=? AND state=?",
        )
        .bind(state_name(next.state)?)
        .bind(encode(next)?)
        .bind(updated_at)
        .bind(tenant_id.as_str())
        .bind(expected.plan.id.to_string())
        .bind(state_name(expected.state)?)
        .execute(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        Ok(result.rows_affected() == 1)
    }

    #[allow(clippy::too_many_lines)] // one atomic SQL transaction
    async fn commit_live_migration_transition(
        &self,
        transition: LiveMigrationTransition<'_>,
    ) -> Result<bool, StorageError> {
        let LiveMigrationTransition {
            tenant_id,
            expected_record,
            next_record,
            expected_execution,
            next_execution,
            expected_instance_state,
            expected_instance_updated_at: _,
            expected_checkpoint_id: _,
            expected_source_fingerprint: _,
            expected_target_sequence: _,
            next_instance_state,
            next_fire_at,
            next_sequence_id,
            next_context,
            checkpoint,
            forbid_effects_epoch,
        } = transition;
        transition.validate()?;
        let mut tx = super::helpers::begin_immediate(&self.pool).await?;
        if !super::local_migration::lock_transition(&mut tx, &transition).await? {
            tx.rollback().await?;
            return Ok(false);
        }
        if let Some(epoch) = forbid_effects_epoch {
            let blocked: i64 = sqlx::query_scalar(
                "SELECT EXISTS(
                   SELECT 1 FROM effect_receipts
                   WHERE tenant_id=? AND continuity_id=?
                     AND CAST(json_extract(record, '$.epoch') AS INTEGER)=?
                     AND state IN ('dispatched','committed','unknown','verified'))",
            )
            .bind(tenant_id.as_str())
            .bind(expected_execution.continuity_id.to_string())
            .bind(to_i64(epoch.get(), "effect epoch")?)
            .fetch_one(&mut *tx)
            .await
            .map_err(|error| StorageError::Query(error.to_string()))?;
            if blocked != 0 {
                tx.rollback()
                    .await
                    .map_err(|error| StorageError::Query(error.to_string()))?;
                return Ok(false);
            }
        }
        let updated_at = next_execution.updated_at.to_rfc3339();
        let migration = sqlx::query(
            "UPDATE live_migrations SET state=?, record=?, updated_at=?
             WHERE tenant_id=? AND id=? AND state=?",
        )
        .bind(state_name(next_record.state)?)
        .bind(encode(next_record)?)
        .bind(&updated_at)
        .bind(tenant_id.as_str())
        .bind(expected_record.plan.id.to_string())
        .bind(state_name(expected_record.state)?)
        .execute(&mut *tx)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        let continuity = sqlx::query(
            "UPDATE continuity_executions
             SET epoch=?, owner_runtime_id=?, state=?, record=?, updated_at=?
             WHERE tenant_id=? AND continuity_id=? AND epoch=? AND owner_runtime_id=? AND state <> 'compensating'",
        )
        .bind(to_i64(next_execution.epoch.get(), "next epoch")?)
        .bind(next_execution.owner_runtime_id.to_string())
        .bind(state_name(next_execution.state)?)
        .bind(encode(next_execution)?)
        .bind(&updated_at)
        .bind(tenant_id.as_str())
        .bind(expected_execution.continuity_id.to_string())
        .bind(to_i64(expected_execution.epoch.get(), "expected epoch")?)
        .bind(expected_execution.owner_runtime_id.to_string())
        .execute(&mut *tx)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        let instance = sqlx::query(
            "UPDATE task_instances
             SET sequence_id=?, context=?, state=?, next_fire_at=?, claimed_at=NULL, updated_at=?
             WHERE id=? AND tenant_id=? AND state=?",
        )
        .bind(next_sequence_id.to_string())
        .bind(serde_json::to_string(next_context).map_err(StorageError::Serialization)?)
        .bind(state_name(next_instance_state)?)
        .bind(next_fire_at.map(|t| t.to_rfc3339()))
        .bind(&updated_at)
        .bind(expected_execution.current_instance_id.to_string())
        .bind(tenant_id.as_str())
        .bind(state_name(expected_instance_state)?)
        .execute(&mut *tx)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        if migration.rows_affected() != 1
            || continuity.rows_affected() != 1
            || instance.rows_affected() != 1
        {
            tx.rollback()
                .await
                .map_err(|error| StorageError::Query(error.to_string()))?;
            return Ok(false);
        }
        // In-place migration keeps native nodes and suspension identities.
        sqlx::query(
            "INSERT INTO checkpoints (id,instance_id,checkpoint_data,created_at)
             VALUES (?,?,?,?)",
        )
        .bind(checkpoint.id.to_string())
        .bind(checkpoint.instance_id.to_string())
        .bind(
            serde_json::to_string(&checkpoint.checkpoint_data)
                .map_err(StorageError::Serialization)?,
        )
        .bind(checkpoint.created_at.to_rfc3339())
        .execute(&mut *tx)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        let location = ContinuityLocation {
            continuity_id: next_execution.continuity_id,
            tenant_id: next_execution.tenant_id.clone(),
            epoch: next_execution.epoch,
            runtime_id: next_execution.owner_runtime_id,
            instance_id: next_execution.current_instance_id,
            handoff_id: None,
            entered_at: next_execution.updated_at,
        };
        sqlx::query(
            "INSERT INTO continuity_locations
             (tenant_id,continuity_id,epoch,runtime_id,instance_id,handoff_id,record,entered_at)
             VALUES (?,?,?,?,?,?,?,?)",
        )
        .bind(tenant_id.as_str())
        .bind(next_execution.continuity_id.to_string())
        .bind(to_i64(next_execution.epoch.get(), "location epoch")?)
        .bind(next_execution.owner_runtime_id.to_string())
        .bind(next_execution.current_instance_id.to_string())
        .bind(Option::<String>::None)
        .bind(encode(&location)?)
        .bind(&updated_at)
        .execute(&mut *tx)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        tx.commit()
            .await
            .map_err(|error| StorageError::Query(error.to_string()))?;
        Ok(true)
    }

    async fn begin_compensation_run(
        &self,
        start: crate::CompensationStart<'_>,
    ) -> Result<bool, StorageError> {
        super::compensation_start::begin(self, start).await
    }

    async fn create_compensation_run(
        &self,
        run: &CompensationRunRecord,
    ) -> Result<bool, StorageError> {
        let result = sqlx::query(
            "INSERT OR IGNORE INTO compensation_runs
             (id,tenant_id,continuity_id,state,version,record,created_at,updated_at)
             VALUES (?,?,?,?,?,?,?,?)",
        )
        .bind(run.id.to_string())
        .bind(run.tenant_id.as_str())
        .bind(run.continuity_id.to_string())
        .bind(state_name(run.state)?)
        .bind(to_i64(run.version, "compensation version")?)
        .bind(encode(run)?)
        .bind(run.created_at.to_rfc3339())
        .bind(run.updated_at.to_rfc3339())
        .execute(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        Ok(result.rows_affected() == 1)
    }

    async fn get_active_compensation_run(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
    ) -> Result<Option<CompensationRunRecord>, StorageError> {
        let row = sqlx::query("SELECT id,tenant_id,continuity_id,state,version,record FROM compensation_runs WHERE tenant_id=?1 AND continuity_id=?2 AND state IN ('planned','running','awaiting_verification')")
            .bind(tenant_id.as_str()).bind(continuity_id.to_string()).fetch_optional(&self.pool).await?;
        row.as_ref().map(compensation_run_from_row).transpose()
    }

    async fn get_compensation_run(
        &self,
        tenant_id: &TenantId,
        id: CompensationRunId,
    ) -> Result<Option<CompensationRunRecord>, StorageError> {
        let row = sqlx::query("SELECT id,tenant_id,continuity_id,state,version,record FROM compensation_runs WHERE tenant_id=?1 AND id=?2")
            .bind(tenant_id.as_str()).bind(id.to_string()).fetch_optional(&self.pool).await?;
        row.as_ref().map(compensation_run_from_row).transpose()
    }

    async fn cas_compensation_run(
        &self,
        tenant_id: &TenantId,
        expected_version: u64,
        next: &CompensationRunRecord,
    ) -> Result<bool, StorageError> {
        crate::compensation_update::validate(tenant_id, expected_version, next)?;
        let result = sqlx::query(
            "UPDATE compensation_runs SET state=?1,version=?2,record=?3,updated_at=?4
             WHERE tenant_id=?5 AND id=?6 AND version=?7 AND continuity_id=?8
               AND json_extract(record,'$.source_instance_id')=?9
               AND json_extract(record,'$.created_at')=json_extract(?3,'$.created_at')",
        )
        .bind(state_name(next.state)?)
        .bind(to_i64(next.version, "compensation version")?)
        .bind(encode(next)?)
        .bind(next.updated_at.to_rfc3339())
        .bind(tenant_id.as_str())
        .bind(next.id.to_string())
        .bind(to_i64(expected_version, "expected compensation version")?)
        .bind(next.continuity_id.to_string())
        .bind(next.source_instance_id.to_string())
        .execute(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        Ok(result.rows_affected() == 1)
    }
}

async fn commit_export(
    store: &SqliteStorage,
    tenant_id: &TenantId,
    expected_handoff: &ExecutionHandoff,
    exported_handoff: &ExecutionHandoff,
    expected_execution: &ContinuityExecution,
    transferring_execution: &ContinuityExecution,
    provenance: Option<&ProvenanceEntry>,
) -> Result<bool, StorageError> {
    if provenance.is_some_and(|entry| {
        entry.tenant_id != *tenant_id
            || entry.continuity_id != exported_handoff.continuity_id
            || entry.epoch != transferring_execution.epoch
            || entry.kind != "capsule_exported"
    }) {
        return Err(StorageError::Constraint(
            "export provenance identity mismatch".into(),
        ));
    }
    let mut transaction = store
        .pool
        .begin()
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
    let ownership = sqlx::query(
        "UPDATE continuity_executions
         SET state = ?, record = ?, updated_at = ?
         WHERE tenant_id = ? AND continuity_id = ? AND epoch = ?
           AND owner_runtime_id = ? AND ((state = 'owned' AND state = ?) OR
             (state = 'transferring' AND EXISTS (
               SELECT 1 FROM capsule_source_cuts c
               WHERE c.tenant_id = continuity_executions.tenant_id
                 AND c.continuity_id = continuity_executions.continuity_id
                 AND c.epoch = continuity_executions.epoch
                 AND c.source_runtime_id = continuity_executions.owner_runtime_id
                 AND c.source_instance_id = json_extract(continuity_executions.record, '$.current_instance_id')
                 AND c.state = 'sealed' AND c.capsule_id = ?
                 AND (json_extract(c.request, '$.destination_runtime_id') IS NULL
                      OR json_extract(c.request, '$.destination_runtime_id') = ?))))
           AND json_extract(record, '$.current_instance_id') = ?",
    )
    .bind(state_name(transferring_execution.state)?)
    .bind(encode(transferring_execution)?)
    .bind(transferring_execution.updated_at.to_rfc3339())
    .bind(tenant_id.as_str())
    .bind(expected_execution.continuity_id.to_string())
    .bind(to_i64(expected_execution.epoch.get(), "expected epoch")?)
    .bind(expected_execution.owner_runtime_id.to_string())
    .bind(state_name(expected_execution.state)?)
    .bind(exported_handoff.capsule_id.map(|id| id.to_string()))
    .bind(exported_handoff.destination_runtime_id.to_string())
    .bind(expected_execution.current_instance_id.to_string())
    .execute(&mut *transaction)
    .await
    .map_err(|error| StorageError::Query(error.to_string()))?;
    if ownership.rows_affected() != 1 {
        transaction
            .rollback()
            .await
            .map_err(|error| StorageError::Query(error.to_string()))?;
        return Ok(false);
    }
    let handoff = sqlx::query(
        "UPDATE execution_handoffs SET state = ?, version = ?, record = ?, updated_at = ?
         WHERE tenant_id = ? AND id = ? AND state = ? AND version = ?",
    )
    .bind(state_name(exported_handoff.state)?)
    .bind(to_i64(
        exported_handoff.version,
        "exported handoff version",
    )?)
    .bind(encode(exported_handoff)?)
    .bind(exported_handoff.updated_at.to_rfc3339())
    .bind(tenant_id.as_str())
    .bind(expected_handoff.id.to_string())
    .bind(state_name(expected_handoff.state)?)
    .bind(to_i64(
        expected_handoff.version,
        "expected handoff version",
    )?)
    .execute(&mut *transaction)
    .await
    .map_err(|error| StorageError::Query(error.to_string()))?;
    if handoff.rows_affected() != 1 {
        transaction
            .rollback()
            .await
            .map_err(|error| StorageError::Query(error.to_string()))?;
        return Ok(false);
    }
    if let Some(entry) = provenance {
        sqlx::query("INSERT INTO provenance_entries (id, continuity_id, tenant_id, epoch, entry_sha256, previous_sha256, record, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)")
            .bind(entry.id.to_string()).bind(entry.continuity_id.to_string())
            .bind(entry.tenant_id.as_str()).bind(to_i64(entry.epoch.get(), "provenance epoch")?)
            .bind(&entry.entry_sha256).bind(&entry.previous_sha256).bind(encode(entry)?)
            .bind(entry.created_at.to_rfc3339()).execute(&mut *transaction).await
            .map_err(|error| StorageError::Query(error.to_string()))?;
    }
    transaction
        .commit()
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
    Ok(true)
}

#[cfg(test)]
mod captured_query_plan_tests {
    use super::*;

    #[tokio::test]
    async fn owner_cas_uses_indexed_identity_proofs() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "EXPLAIN QUERY PLAN {OWNER_CAS_SQL}"
        )))
        .bind(0_i64)
        .bind("runtime")
        .bind("owned")
        .bind("{}")
        .bind("now")
        .bind("tenant")
        .bind("continuity")
        .bind(0_i64)
        .bind("runtime")
        .bind("physical")
        .bind(Option::<&str>::None)
        .fetch_all(storage.pool())
        .await
        .unwrap();
        let plan = rows
            .iter()
            .map(|r| r.get::<String, _>("detail"))
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            plan.contains("idx_capsule_source_cut_instance"),
            "missing source point lookup: {plan}"
        );
        assert!(
            plan.contains("idx_capsule_source_cut_active"),
            "missing continuity point lookup: {plan}"
        );
        assert!(
            plan.contains("SEARCH retired"),
            "missing permanent identity point lookup: {plan}"
        );
        assert!(
            !plan.contains("SCAN cut"),
            "owner CAS scans retained cut history: {plan}"
        );
    }
}
