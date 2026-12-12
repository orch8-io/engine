//! Shared native authority guards and claim-bound local step counting.
use super::SqliteStorage;
use chrono::{DateTime, Utc};
use orch8_types::{
    continuity::{ContinuityExecution, OwnershipState},
    error::StorageError,
    ids::{InstanceId, TenantId},
};

pub(super) async fn increment(
    store: &SqliteStorage,
    tenant: &TenantId,
    instance: InstanceId,
    claim: DateTime<Utc>,
) -> Result<Option<u32>, StorageError> {
    let mut tx = super::helpers::begin_immediate(&store.pool).await?;
    if !lock_ownership_on(&mut tx, tenant, instance).await? {
        tx.rollback().await?;
        return Ok(None);
    }
    let query = format!(
        "UPDATE task_instances SET context=json_set(context,'$.runtime.total_steps_executed',
         MIN(4294967294,MAX(0,COALESCE(json_extract(context,'$.runtime.total_steps_executed'),0)))+1),updated_at=?4
         WHERE id=?1 AND tenant_id=?2 AND state='running' AND claimed_at=?3
         AND NOT EXISTS(SELECT 1 FROM delegation_proxy_instances p WHERE p.instance_id=task_instances.id)
         AND NOT EXISTS(SELECT 1 FROM readonly_instance_history h WHERE h.instance_id=task_instances.id)
         AND NOT EXISTS(SELECT 1 FROM capsule_effect_imports p WHERE p.tenant_id=task_instances.tenant_id AND p.instance_id=task_instances.id AND NOT EXISTS(
             SELECT 1 FROM continuity_executions ce WHERE ce.tenant_id=p.tenant_id AND ce.continuity_id=p.continuity_id AND ce.state IN ('owned','completed') AND json_extract(ce.record,'$.current_instance_id')=task_instances.id))
         AND {allowed}
         RETURNING json_extract(context,'$.runtime.total_steps_executed')",
        allowed = super::mobile_execution::ALLOWED,
    );
    let count: Option<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(query))
        .bind(instance.to_string())
        .bind(tenant.as_str())
        .bind(super::helpers::ts(claim))
        .bind(super::helpers::ts(Utc::now()))
        .fetch_optional(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(count.map(|value| u32::try_from(value).unwrap_or(u32::MAX)))
}

/// Serialize absent enrollment and existing owner changes before native rows.
pub(super) async fn lock_ownership_on(
    conn: &mut sqlx::SqliteConnection,
    tenant: &TenantId,
    instance: InstanceId,
) -> Result<bool, StorageError> {
    let owners: Vec<String> = sqlx::query_scalar(
        "SELECT ce.record FROM continuity_executions ce WHERE ce.tenant_id=?1 AND (
         json_extract(ce.record,'$.current_instance_id')=?2
         OR EXISTS(SELECT 1 FROM continuity_locations cl WHERE cl.tenant_id=ce.tenant_id AND cl.continuity_id=ce.continuity_id AND cl.instance_id=?2)
         OR EXISTS(SELECT 1 FROM capsule_effect_imports p WHERE p.tenant_id=ce.tenant_id AND p.continuity_id=ce.continuity_id AND p.instance_id=?2))",
    ).bind(tenant.as_str()).bind(instance.to_string()).fetch_all(&mut *conn).await?;
    let had_owner = !owners.is_empty();
    let mut local_owner = false;
    for record in owners {
        let owner: ContinuityExecution = serde_json::from_str(&record)?;
        // A current owner takes precedence over historical source locations,
        // matching the ordinary local-ownership lookup. Import guards below
        // independently reject a quarantined namespace with a foreign owner.
        if owner.current_instance_id == instance {
            if !matches!(
                owner.state,
                OwnershipState::Owned | OwnershipState::Completed
            ) {
                return Ok(false);
            }
            local_owner = true;
        }
    }
    if had_owner && !local_owner {
        return Ok(false);
    }
    Ok(true)
}

/// Check mobile/native write restrictions after replay and the write reservation.
pub(super) async fn native_writable_on(
    conn: &mut sqlx::SqliteConnection,
    tenant: &TenantId,
    instance: InstanceId,
) -> Result<bool, StorageError> {
    let query = format!(
        "SELECT EXISTS(SELECT 1 FROM task_instances WHERE id=?1 AND tenant_id=?2
         AND NOT EXISTS(SELECT 1 FROM delegation_proxy_instances p WHERE p.instance_id=task_instances.id)
         AND NOT EXISTS(SELECT 1 FROM readonly_instance_history h WHERE h.instance_id=task_instances.id)
         AND NOT EXISTS(SELECT 1 FROM capsule_effect_imports p WHERE p.tenant_id=task_instances.tenant_id AND p.instance_id=task_instances.id AND NOT EXISTS(
             SELECT 1 FROM continuity_executions ce WHERE ce.tenant_id=p.tenant_id AND ce.continuity_id=p.continuity_id AND ce.state IN ('owned','completed') AND json_extract(ce.record,'$.current_instance_id')=task_instances.id))
         AND {allowed})",
        allowed = super::mobile_execution::ALLOWED,
    );
    Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(query))
        .bind(instance.to_string())
        .bind(tenant.as_str())
        .fetch_one(conn)
        .await?)
}
