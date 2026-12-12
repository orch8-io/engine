use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Serialize, de::DeserializeOwned};
use sqlx::Row;

use orch8_types::continuity::ContinuityId;
use orch8_types::continuity_advanced::{
    AttentionTask, AttentionTaskId, BudgetReservation, BudgetReservationId, EvaluationScore,
    InvariantId, InvariantResult, InvariantResultId, ReservationState, WhatIfRunRecord,
    WorkflowInvariant,
};
use orch8_types::error::StorageError;
use orch8_types::ids::{SequenceId, TenantId};
use orch8_types::instance::{Budget, BudgetUsage};

use super::PostgresStorage;

fn encode<T: Serialize>(value: &T) -> Result<serde_json::Value, StorageError> {
    serde_json::to_value(value).map_err(StorageError::Serialization)
}

fn decode<T: DeserializeOwned>(value: serde_json::Value) -> Result<T, StorageError> {
    serde_json::from_value(value).map_err(StorageError::Serialization)
}

fn state_name<T: Serialize>(value: T) -> Result<String, StorageError> {
    encode(&value)?
        .as_str()
        .map(ToOwned::to_owned)
        .ok_or_else(|| StorageError::Query("state did not serialize as a string".into()))
}

#[async_trait]
impl crate::InvariantStore for PostgresStorage {
    async fn create_workflow_invariant(
        &self,
        invariant: &WorkflowInvariant,
    ) -> Result<(), StorageError> {
        sqlx::query(
            "INSERT INTO workflow_invariants
             (id, tenant_id, sequence_id, sequence_version, enabled, record, created_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7)",
        )
        .bind(invariant.id.into_uuid())
        .bind(invariant.tenant_id.as_str())
        .bind(invariant.sequence_id.into_uuid())
        .bind(invariant.sequence_version)
        .bind(invariant.enabled)
        .bind(encode(invariant)?)
        .bind(invariant.created_at)
        .execute(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        Ok(())
    }

    async fn list_effect_commit_guards(
        &self,
        tenant_id: &TenantId,
        sequence_id: SequenceId,
        sequence_version: i32,
        kind: orch8_types::continuity::EffectKind,
        limit: u32,
    ) -> Result<Vec<WorkflowInvariant>, StorageError> {
        let rows = sqlx::query(
            "SELECT record FROM workflow_invariants
             WHERE tenant_id = $1 AND sequence_id = $2 AND enabled
               AND (sequence_version IS NULL OR sequence_version = $3)
               AND record->>'commit_guard' = 'true'
               AND record->'rule'->>'type' = 'effect_at_most_once'
               AND record->'rule'->>'kind' = $4
             ORDER BY created_at, id LIMIT $5",
        )
        .bind(tenant_id.as_str())
        .bind(sequence_id.into_uuid())
        .bind(sequence_version)
        .bind(state_name(kind)?)
        .bind(i64::from(limit.min(10_000)))
        .fetch_all(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        rows.into_iter()
            .map(|row| decode(row.get("record")))
            .collect()
    }

    async fn list_workflow_invariants(
        &self,
        tenant_id: &TenantId,
        sequence_id: SequenceId,
        sequence_version: i32,
        limit: u32,
    ) -> Result<Vec<WorkflowInvariant>, StorageError> {
        let rows = sqlx::query(
            "SELECT record FROM workflow_invariants
             WHERE tenant_id = $1 AND sequence_id = $2 AND enabled
               AND (sequence_version IS NULL OR sequence_version = $3)
             ORDER BY created_at, id LIMIT $4",
        )
        .bind(tenant_id.as_str())
        .bind(sequence_id.into_uuid())
        .bind(sequence_version)
        .bind(i64::from(limit.min(10_000)))
        .fetch_all(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        rows.into_iter()
            .map(|row| decode(row.get("record")))
            .collect()
    }

    async fn get_enabled_workflow_invariant(
        &self,
        tenant_id: &TenantId,
        sequence_id: SequenceId,
        sequence_version: i32,
        id: InvariantId,
    ) -> Result<Option<WorkflowInvariant>, StorageError> {
        let row = sqlx::query(
            "SELECT record FROM workflow_invariants
             WHERE id = $1 AND tenant_id = $2 AND sequence_id = $3 AND enabled
               AND (sequence_version IS NULL OR sequence_version = $4)",
        )
        .bind(id.into_uuid())
        .bind(tenant_id.as_str())
        .bind(sequence_id.into_uuid())
        .bind(sequence_version)
        .fetch_optional(&self.pool)
        .await?;
        row.map(|row| decode(row.get("record"))).transpose()
    }

    async fn append_invariant_result(
        &self,
        tenant_id: &TenantId,
        result: &InvariantResult,
    ) -> Result<bool, StorageError> {
        let inserted = sqlx::query(
            "INSERT INTO invariant_results
             (id, invariant_id, tenant_id, continuity_id, epoch, status,
              dedupe_key, record, evaluated_at)
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
             ON CONFLICT (tenant_id, dedupe_key) DO NOTHING",
        )
        .bind(result.id.into_uuid())
        .bind(result.invariant_id.into_uuid())
        .bind(tenant_id.as_str())
        .bind(result.continuity_id.into_uuid())
        .bind(
            i64::try_from(result.epoch.get())
                .map_err(|_| StorageError::Query("invariant result epoch exceeds BIGINT".into()))?,
        )
        .bind(state_name(result.status)?)
        .bind(&result.dedupe_key)
        .bind(encode(result)?)
        .bind(result.evaluated_at)
        .execute(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        Ok(inserted.rows_affected() == 1)
    }

    async fn list_invariant_results(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
        limit: u32,
    ) -> Result<Vec<InvariantResult>, StorageError> {
        let rows = sqlx::query(
            "SELECT record FROM invariant_results
             WHERE tenant_id = $1 AND continuity_id = $2
             ORDER BY evaluated_at DESC, id DESC LIMIT $3",
        )
        .bind(tenant_id.as_str())
        .bind(continuity_id.into_uuid())
        .bind(i64::from(limit.min(10_000)))
        .fetch_all(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        rows.into_iter()
            .map(|row| decode(row.get("record")))
            .collect()
    }

    async fn get_invariant_result(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
        id: InvariantResultId,
    ) -> Result<Option<InvariantResult>, StorageError> {
        let row = sqlx::query(
            "SELECT record FROM invariant_results WHERE tenant_id = $1 AND continuity_id = $2 AND id = $3",
        )
        .bind(tenant_id.as_str())
        .bind(continuity_id.into_uuid())
        .bind(id.into_uuid())
        .fetch_optional(&self.pool)
        .await?;
        row.map(|row| decode(row.get("record"))).transpose()
    }

    async fn save_what_if_run(&self, run: &WhatIfRunRecord) -> Result<(), StorageError> {
        sqlx::query(
            "INSERT INTO what_if_runs (id, tenant_id, continuity_id, record, created_at)
             VALUES ($1,$2,$3,$4,$5)",
        )
        .bind(run.scenario.id.into_uuid())
        .bind(run.scenario.tenant_id.as_str())
        .bind(run.scenario.source.continuity_id.into_uuid())
        .bind(encode(run)?)
        .bind(run.created_at)
        .execute(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        Ok(())
    }

    async fn list_what_if_runs(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
        limit: u32,
    ) -> Result<Vec<WhatIfRunRecord>, StorageError> {
        let rows = sqlx::query(
            "SELECT record FROM what_if_runs
             WHERE tenant_id=$1 AND continuity_id=$2
             ORDER BY created_at DESC, id DESC LIMIT $3",
        )
        .bind(tenant_id.as_str())
        .bind(continuity_id.into_uuid())
        .bind(i64::from(limit.min(10_000)))
        .fetch_all(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        rows.into_iter()
            .map(|row| decode(row.get("record")))
            .collect()
    }
}

#[async_trait]
impl crate::EvaluationStore for PostgresStorage {
    async fn append_evaluation_score(&self, score: &EvaluationScore) -> Result<bool, StorageError> {
        let inserted = sqlx::query(
            "INSERT INTO evaluation_scores
             (id, tenant_id, continuity_id, dedupe_key, deferred, record, created_at)
             VALUES ($1,$2,$3,$4,$5,$6,$7)
             ON CONFLICT (tenant_id, dedupe_key) DO NOTHING",
        )
        .bind(score.id.into_uuid())
        .bind(score.tenant_id.as_str())
        .bind(score.continuity_id.into_uuid())
        .bind(&score.dedupe_key)
        .bind(score.deferred)
        .bind(encode(score)?)
        .bind(score.created_at)
        .execute(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        Ok(inserted.rows_affected() == 1)
    }

    async fn list_evaluation_scores(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
        limit: u32,
    ) -> Result<Vec<EvaluationScore>, StorageError> {
        let rows = sqlx::query(
            "SELECT record FROM evaluation_scores
             WHERE tenant_id = $1 AND continuity_id = $2
             ORDER BY created_at DESC, id DESC LIMIT $3",
        )
        .bind(tenant_id.as_str())
        .bind(continuity_id.into_uuid())
        .bind(i64::from(limit.min(10_000)))
        .fetch_all(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        rows.into_iter()
            .map(|row| decode(row.get("record")))
            .collect()
    }
}

#[async_trait]
impl crate::AttentionStore for PostgresStorage {
    async fn create_attention_task(&self, task: &AttentionTask) -> Result<(), StorageError> {
        sqlx::query(
            "INSERT INTO attention_tasks
             (id, tenant_id, continuity_id, state, assignee, lease_expires_at, deadline, record)
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
        )
        .bind(task.id.into_uuid())
        .bind(task.tenant_id.as_str())
        .bind(task.continuity_id.into_uuid())
        .bind(state_name(task.state)?)
        .bind(&task.assignee)
        .bind(task.lease_expires_at)
        .bind(task.deadline)
        .bind(encode(task)?)
        .execute(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        Ok(())
    }

    async fn get_attention_task(
        &self,
        tenant_id: &TenantId,
        id: AttentionTaskId,
    ) -> Result<Option<AttentionTask>, StorageError> {
        let row = sqlx::query("SELECT record FROM attention_tasks WHERE tenant_id=$1 AND id=$2")
            .bind(tenant_id.as_str())
            .bind(id.into_uuid())
            .fetch_optional(&self.pool)
            .await
            .map_err(|error| StorageError::Query(error.to_string()))?;
        row.map(|row| decode(row.get("record"))).transpose()
    }

    async fn list_attention_tasks(
        &self,
        tenant_id: &TenantId,
        state: orch8_types::continuity_advanced::AttentionState,
        after: Option<(DateTime<Utc>, AttentionTaskId)>,
        limit: u32,
    ) -> Result<Vec<AttentionTask>, StorageError> {
        let rows = sqlx::query(
            "SELECT record, deadline FROM attention_tasks
             WHERE tenant_id=$1 AND state=$2 AND ($3::timestamptz IS NULL OR (deadline,id)>($3,$4))
             ORDER BY deadline, id LIMIT $5",
        )
        .bind(tenant_id.as_str())
        .bind(state_name(state)?)
        .bind(after.map(|(deadline, _)| deadline))
        .bind(after.map(|(_, id)| id.into_uuid()))
        .bind(i64::from(limit.min(101)))
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|row| {
                let mut task: AttentionTask = decode(row.get("record"))?;
                task.deadline = row.get("deadline");
                Ok(task)
            })
            .collect()
    }

    async fn claim_attention_task(
        &self,
        tenant_id: &TenantId,
        expected: &AttentionTask,
        assigned: &AttentionTask,
        now: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        let updated = sqlx::query(
            "UPDATE attention_tasks SET state=$1, assignee=$2, lease_expires_at=$3, record=$4
             WHERE tenant_id=$5 AND id=$6 AND state=$7 AND deadline>$8",
        )
        .bind(state_name(assigned.state)?)
        .bind(&assigned.assignee)
        .bind(assigned.lease_expires_at)
        .bind(encode(assigned)?)
        .bind(tenant_id.as_str())
        .bind(expected.id.into_uuid())
        .bind(state_name(expected.state)?)
        .bind(now)
        .execute(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        Ok(updated.rows_affected() == 1)
    }

    async fn reassign_expired_attention_task(
        &self,
        expected: &AttentionTask,
        assigned: &AttentionTask,
        now: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        let updated = sqlx::query(
            "UPDATE attention_tasks SET assignee=$1, lease_expires_at=$2, record=$3
             WHERE tenant_id=$4 AND id=$5 AND state='assigned'
               AND assignee=$6 AND lease_expires_at<=$7 AND deadline>$7",
        )
        .bind(&assigned.assignee)
        .bind(assigned.lease_expires_at)
        .bind(encode(assigned)?)
        .bind(expected.tenant_id.as_str())
        .bind(expected.id.into_uuid())
        .bind(&expected.assignee)
        .bind(now)
        .execute(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        Ok(updated.rows_affected() == 1)
    }

    async fn decide_attention_task(
        &self,
        expected: &AttentionTask,
        decided: &AttentionTask,
        now: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        let updated = sqlx::query(
            "UPDATE attention_tasks SET state='decided', record=$1
             WHERE tenant_id=$2 AND id=$3 AND state='assigned'
               AND assignee=$4 AND lease_expires_at>$5 AND deadline>$5",
        )
        .bind(encode(decided)?)
        .bind(expected.tenant_id.as_str())
        .bind(expected.id.into_uuid())
        .bind(&expected.assignee)
        .bind(now)
        .execute(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        Ok(updated.rows_affected() == 1)
    }

    async fn reserve_budget(
        &self,
        reservation: &BudgetReservation,
        budget: &Budget,
    ) -> Result<bool, StorageError> {
        let usage = reservation.requested;
        if usage_values(usage).iter().any(|value| *value < 0) {
            return Ok(false);
        }
        let mut transaction = self
            .pool
            .begin()
            .await
            .map_err(|error| StorageError::Query(error.to_string()))?;
        let locked = sqlx::query(
            "SELECT continuity_id FROM continuity_executions
             WHERE tenant_id=$1 AND continuity_id=$2 AND epoch=$3 FOR UPDATE",
        )
        .bind(reservation.tenant_id.as_str())
        .bind(reservation.continuity_id.into_uuid())
        .bind(
            i64::try_from(reservation.epoch.get())
                .map_err(|_| StorageError::Query("budget epoch exceeds BIGINT".into()))?,
        )
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        if locked.is_none() {
            transaction
                .rollback()
                .await
                .map_err(|error| StorageError::Query(error.to_string()))?;
            return Ok(false);
        }
        let row = sqlx::query(
            "SELECT COALESCE(SUM(cost_microunits),0)::BIGINT cost,
                    COALESCE(SUM(wall_time_ms),0)::BIGINT wall,
                    COALESCE(SUM(external_calls),0)::BIGINT calls,
                    COALESCE(SUM(bytes_transferred),0)::BIGINT bytes,
                    COALESCE(SUM(energy_millijoules),0)::BIGINT energy,
                    COALESCE(SUM(attention_units),0)::BIGINT attention
             FROM budget_reservations
             WHERE tenant_id=$1 AND continuity_id=$2 AND epoch=$3
               AND state IN ('reserved', 'reconciled')",
        )
        .bind(reservation.tenant_id.as_str())
        .bind(reservation.continuity_id.into_uuid())
        .bind(i64::try_from(reservation.epoch.get()).unwrap_or(i64::MAX))
        .fetch_one(&mut *transaction)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        let active = decode_budget_usage(&row)?;
        if budget
            .first_extended_breach(add_usage(active, usage))
            .is_some()
        {
            transaction
                .rollback()
                .await
                .map_err(|error| StorageError::Query(error.to_string()))?;
            return Ok(false);
        }
        sqlx::query(
            "INSERT INTO budget_reservations
             (id,tenant_id,continuity_id,epoch,state,cost_microunits,wall_time_ms,
              external_calls,bytes_transferred,energy_millijoules,attention_units,record,created_at)
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)",
        )
        .bind(reservation.id.into_uuid())
        .bind(reservation.tenant_id.as_str())
        .bind(reservation.continuity_id.into_uuid())
        .bind(
            i64::try_from(reservation.epoch.get())
                .map_err(|_| StorageError::Query("budget epoch exceeds BIGINT".into()))?,
        )
        .bind(state_name(reservation.state)?)
        .bind(usage.cost_microunits)
        .bind(usage.wall_time_ms)
        .bind(usage.external_calls)
        .bind(usage.bytes_transferred)
        .bind(usage.energy_millijoules)
        .bind(usage.attention_units)
        .bind(encode(reservation)?)
        .bind(reservation.created_at)
        .execute(&mut *transaction)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        transaction
            .commit()
            .await
            .map_err(|error| StorageError::Query(error.to_string()))?;
        Ok(true)
    }

    async fn get_budget_reservation(
        &self,
        tenant_id: &TenantId,
        id: BudgetReservationId,
    ) -> Result<Option<BudgetReservation>, StorageError> {
        let row =
            sqlx::query("SELECT record FROM budget_reservations WHERE tenant_id=$1 AND id=$2")
                .bind(tenant_id.as_str())
                .bind(id.into_uuid())
                .fetch_optional(&self.pool)
                .await
                .map_err(|error| StorageError::Query(error.to_string()))?;
        row.map(|row| decode(row.get("record"))).transpose()
    }

    async fn list_budget_reservations(
        &self,
        tenant_id: &TenantId,
        continuity_id: ContinuityId,
        limit: u32,
    ) -> Result<Vec<BudgetReservation>, StorageError> {
        let rows = sqlx::query(
            "SELECT record FROM budget_reservations
             WHERE tenant_id=$1 AND continuity_id=$2
             ORDER BY created_at DESC, id DESC LIMIT $3",
        )
        .bind(tenant_id.as_str())
        .bind(continuity_id.into_uuid())
        .bind(i64::from(limit.min(1_000)))
        .fetch_all(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        rows.into_iter()
            .map(|row| decode(row.get("record")))
            .collect()
    }

    async fn settle_budget_reservation(
        &self,
        reservation: &BudgetReservation,
    ) -> Result<bool, StorageError> {
        let usage = match reservation.state {
            ReservationState::Reconciled => reservation.actual.ok_or_else(|| {
                StorageError::Query("reconciled reservation requires actual usage".into())
            })?,
            ReservationState::Released => BudgetUsage::default(),
            ReservationState::Reserved => return Ok(false),
        };
        if usage_values(usage).iter().any(|value| *value < 0) {
            return Ok(false);
        }
        let result = sqlx::query(
            "UPDATE budget_reservations
             SET state=$1, cost_microunits=$2, wall_time_ms=$3, external_calls=$4,
                 bytes_transferred=$5, energy_millijoules=$6, attention_units=$7, record=$8
             WHERE tenant_id=$9 AND id=$10 AND continuity_id=$11 AND epoch=$12
               AND state='reserved'",
        )
        .bind(state_name(reservation.state)?)
        .bind(usage.cost_microunits)
        .bind(usage.wall_time_ms)
        .bind(usage.external_calls)
        .bind(usage.bytes_transferred)
        .bind(usage.energy_millijoules)
        .bind(usage.attention_units)
        .bind(encode(reservation)?)
        .bind(reservation.tenant_id.as_str())
        .bind(reservation.id.into_uuid())
        .bind(reservation.continuity_id.into_uuid())
        .bind(i64::try_from(reservation.epoch.get()).unwrap_or(i64::MAX))
        .execute(&self.pool)
        .await
        .map_err(|error| StorageError::Query(error.to_string()))?;
        Ok(result.rows_affected() == 1)
    }
}

fn usage_values(usage: BudgetUsage) -> [i64; 6] {
    [
        usage.cost_microunits,
        usage.wall_time_ms,
        usage.external_calls,
        usage.bytes_transferred,
        usage.energy_millijoules,
        usage.attention_units,
    ]
}

fn decode_budget_usage(row: &sqlx::postgres::PgRow) -> Result<BudgetUsage, StorageError> {
    let get = |column| {
        row.try_get(column)
            .map_err(|error| StorageError::Query(error.to_string()))
    };
    Ok(BudgetUsage {
        cost_microunits: get("cost")?,
        wall_time_ms: get("wall")?,
        external_calls: get("calls")?,
        bytes_transferred: get("bytes")?,
        energy_millijoules: get("energy")?,
        attention_units: get("attention")?,
    })
}

fn add_usage(left: BudgetUsage, right: BudgetUsage) -> BudgetUsage {
    let left = usage_values(left);
    let right = usage_values(right);
    BudgetUsage {
        cost_microunits: left[0].saturating_add(right[0]),
        wall_time_ms: left[1].saturating_add(right[1]),
        external_calls: left[2].saturating_add(right[2]),
        bytes_transferred: left[3].saturating_add(right[3]),
        energy_millijoules: left[4].saturating_add(right[4]),
        attention_units: left[5].saturating_add(right[5]),
    }
}
