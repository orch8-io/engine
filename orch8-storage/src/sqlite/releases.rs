//! Workflow release storage (release control plane) — SQLite.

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

use super::SqliteStorage;
use super::helpers::parse_ts;
use super::helpers::ts;

pub(super) async fn terminal_runs(
    storage: &SqliteStorage,
    release: &WorkflowRelease,
    variant: ReleaseVariant,
    limit: u32,
) -> Result<Vec<(Uuid, InstanceState)>, StorageError> {
    let (sequence, tag) = match variant {
        ReleaseVariant::Baseline => (release.baseline_sequence_id, "baseline"),
        ReleaseVariant::Candidate => (release.candidate_sequence_id, "candidate"),
    };
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT id, state FROM task_instances
         WHERE tenant_id = ?1 AND sequence_id = ?2 AND created_at >= ?3
           AND state IN ('completed', 'failed', 'cancelled')
           AND json_extract(metadata, '$.release.release_id') = ?4
           AND json_extract(metadata, '$.release.variant') = ?5
         ORDER BY updated_at DESC, id DESC
         LIMIT ?6",
    )
    .bind(release.tenant_id.as_str())
    .bind(sequence.into_uuid().to_string())
    .bind(ts(release.canary_started_at.unwrap_or(release.created_at)))
    .bind(release.id.to_string())
    .bind(tag)
    .bind(i64::from(limit))
    .fetch_all(&storage.pool)
    .await?;
    rows.into_iter()
        .map(|(id, state)| {
            Ok((
                parse_uuid(&id)?,
                InstanceState::from_str(&state).map_err(StorageError::Query)?,
            ))
        })
        .collect()
}

pub(super) fn parse_uuid(s: &str) -> Result<Uuid, StorageError> {
    Uuid::parse_str(s).map_err(|e| StorageError::Query(e.to_string()))
}

pub(super) fn row_to_release(
    row: &sqlx::sqlite::SqliteRow,
) -> Result<WorkflowRelease, StorageError> {
    let state: String = row.get("state");
    let in_flight: String = row.get("in_flight_policy");
    let gates: String = row.get("gates");
    let summary: Option<String> = row.get("validation_summary");
    let canary_started: Option<String> = row.get("canary_started_at");
    Ok(WorkflowRelease {
        id: parse_uuid(row.get::<&str, _>("id"))?,
        tenant_id: TenantId::unchecked(row.get::<String, _>("tenant_id")),
        namespace: Namespace::new(row.get::<String, _>("namespace")),
        sequence_name: row.get("sequence_name"),
        baseline_sequence_id: SequenceId::from_uuid(parse_uuid(
            row.get::<&str, _>("baseline_sequence_id"),
        )?),
        baseline_version: row.get("baseline_version"),
        candidate_sequence_id: SequenceId::from_uuid(parse_uuid(
            row.get::<&str, _>("candidate_sequence_id"),
        )?),
        candidate_version: row.get("candidate_version"),
        state: ReleaseState::from_str(&state).map_err(StorageError::Query)?,
        canary_percent: u8::try_from(row.get::<i64, _>("canary_percent")).unwrap_or(0),
        gates: serde_json::from_str(&gates)?,
        in_flight_policy: serde_json::from_value(serde_json::Value::String(in_flight))?,
        validation_summary: summary.as_deref().map(serde_json::from_str).transpose()?,
        canary_started_at: canary_started.as_deref().map(parse_ts).transpose()?,
        target: row
            .try_get::<Option<String>, _>("target")
            .ok()
            .flatten()
            .as_deref()
            .map(serde_json::from_str)
            .transpose()?,
        created_at: parse_ts(row.get::<&str, _>("created_at"))?,
        updated_at: parse_ts(row.get::<&str, _>("updated_at"))?,
    })
}

pub(super) const RELEASE_COLUMNS: &str = "id, tenant_id, namespace, sequence_name, baseline_sequence_id, \
     baseline_version, candidate_sequence_id, candidate_version, state, canary_percent, gates, \
     in_flight_policy, validation_summary, canary_started_at, created_at, updated_at, target";

pub(super) async fn matches_locked_release(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    release: &WorkflowRelease,
) -> Result<bool, StorageError> {
    let current: Option<(String, Option<String>)> = sqlx::query_as(
        "SELECT updated_at, target FROM workflow_releases
         WHERE id = ?1 AND tenant_id = ?2 AND candidate_sequence_id = ?3 AND state = ?4
           AND canary_percent = ?5",
    )
    .bind(release.id.to_string())
    .bind(release.tenant_id.as_str())
    .bind(release.candidate_sequence_id.to_string())
    .bind(release.state.as_str())
    .bind(i64::from(release.canary_percent))
    .fetch_optional(&mut **tx)
    .await?;
    let Some((updated_at, target)) = current else {
        return Ok(false);
    };
    let target: Option<ReleaseTarget> = target.as_deref().map(serde_json::from_str).transpose()?;
    Ok(parse_ts(&updated_at)? == release.updated_at && target == release.target)
}
