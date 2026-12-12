//! Workflow release storage (release control plane) — `PostgreSQL`.

use std::str::FromStr;

use sqlx::Row;
use uuid::Uuid;

use orch8_types::error::StorageError;
use orch8_types::ids::Namespace;
use orch8_types::ids::SequenceId;
use orch8_types::ids::TenantId;
use orch8_types::instance::InstanceState;
use orch8_types::release::ReleaseState;
use orch8_types::release::ReleaseTarget;
use orch8_types::release::ReleaseVariant;
use orch8_types::release::WorkflowRelease;

use super::PostgresStorage;

pub(super) async fn terminal_runs(
    storage: &PostgresStorage,
    release: &WorkflowRelease,
    variant: ReleaseVariant,
    limit: u32,
) -> Result<Vec<(Uuid, InstanceState)>, StorageError> {
    let sequence = match variant {
        ReleaseVariant::Baseline => release.baseline_sequence_id,
        ReleaseVariant::Candidate => release.candidate_sequence_id,
    };
    let rows: Vec<(Uuid, String)> = sqlx::query_as(
        "SELECT id, state FROM task_instances
         WHERE tenant_id = $1 AND sequence_id = $2 AND created_at >= $3
           AND state IN ('completed', 'failed', 'cancelled')
           AND metadata @> $4
         ORDER BY updated_at DESC, id DESC
         LIMIT $5",
    )
    .bind(release.tenant_id.as_str())
    .bind(sequence.into_uuid())
    .bind(release.canary_started_at.unwrap_or(release.created_at))
    .bind(serde_json::json!({"release": {"release_id": release.id, "variant": variant}}))
    .bind(i64::from(limit))
    .fetch_all(&storage.pool)
    .await?;
    rows.into_iter()
        .map(|(id, state)| {
            Ok((
                id,
                InstanceState::from_str(&state).map_err(StorageError::Query)?,
            ))
        })
        .collect()
}

pub(super) fn row_to_release(row: &sqlx::postgres::PgRow) -> Result<WorkflowRelease, StorageError> {
    let state: String = row.get("state");
    let in_flight: String = row.get("in_flight_policy");
    Ok(WorkflowRelease {
        id: row.get("id"),
        tenant_id: TenantId::unchecked(row.get::<String, _>("tenant_id")),
        namespace: Namespace::new(row.get::<String, _>("namespace")),
        sequence_name: row.get("sequence_name"),
        baseline_sequence_id: SequenceId::from_uuid(row.get("baseline_sequence_id")),
        baseline_version: row.get("baseline_version"),
        candidate_sequence_id: SequenceId::from_uuid(row.get("candidate_sequence_id")),
        candidate_version: row.get("candidate_version"),
        state: ReleaseState::from_str(&state).map_err(StorageError::Query)?,
        canary_percent: u8::try_from(row.get::<i16, _>("canary_percent")).unwrap_or(0),
        gates: serde_json::from_value(row.get("gates"))?,
        in_flight_policy: serde_json::from_value(serde_json::Value::String(in_flight))?,
        validation_summary: row.get("validation_summary"),
        canary_started_at: row.get("canary_started_at"),
        target: row
            .get::<Option<serde_json::Value>, _>("target")
            .map(serde_json::from_value)
            .transpose()?,
        created_at: row.get("created_at"),
        updated_at: row.get("updated_at"),
    })
}

pub(super) const RELEASE_COLUMNS: &str = "id, tenant_id, namespace, sequence_name, baseline_sequence_id, \
     baseline_version, candidate_sequence_id, candidate_version, state, canary_percent, gates, \
     in_flight_policy, validation_summary, canary_started_at, created_at, updated_at, target";

pub(super) fn policy_str(release: &WorkflowRelease) -> String {
    serde_json::to_value(release.in_flight_policy)
        .ok()
        .and_then(|v| v.as_str().map(ToString::to_string))
        .unwrap_or_else(|| "pin".to_string())
}

pub(super) async fn matches_locked_release(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    release: &WorkflowRelease,
) -> Result<bool, StorageError> {
    let locked: Option<Option<sqlx::types::Json<ReleaseTarget>>> = sqlx::query_scalar(
        "SELECT target FROM workflow_releases
         WHERE id = $1 AND tenant_id = $2 AND candidate_sequence_id = $3 AND state = $4
           AND updated_at = $5 AND canary_percent = $6
         FOR UPDATE",
    )
    .bind(release.id)
    .bind(release.tenant_id.as_str())
    .bind(release.candidate_sequence_id.into_uuid())
    .bind(release.state.as_str())
    .bind(release.updated_at)
    .bind(i16::from(release.canary_percent))
    .fetch_optional(&mut **tx)
    .await?;
    Ok(locked.is_some_and(|target| target.map(|target| target.0) == release.target))
}
