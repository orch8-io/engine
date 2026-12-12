//! Shared native authority locks and claim-bound local step counting.
use super::PostgresStorage;
use chrono::{DateTime, Utc};
use orch8_types::{
    continuity::{ContinuityExecution, OwnershipState},
    error::StorageError,
    ids::{InstanceId, TenantId},
};

pub(super) async fn increment(
    store: &PostgresStorage,
    tenant: &TenantId,
    instance: InstanceId,
    claim: DateTime<Utc>,
) -> Result<Option<u32>, StorageError> {
    let mut tx = store.pool.begin().await?;
    if !lock_ownership_on(&mut tx, tenant, instance).await? {
        tx.rollback().await?;
        return Ok(None);
    }
    let held: Option<uuid::Uuid> =
        sqlx::query_scalar("SELECT id FROM task_instances WHERE id=$1 AND tenant_id=$2 FOR UPDATE")
            .bind(instance.into_uuid())
            .bind(tenant.as_str())
            .fetch_optional(&mut *tx)
            .await?;
    if held.is_none() {
        tx.rollback().await?;
        return Ok(None);
    }
    let count: Option<i64> = sqlx::query_scalar(
        "UPDATE task_instances SET context=jsonb_set(context,ARRAY['runtime','total_steps_executed'],
         to_jsonb(LEAST(4294967294::bigint,GREATEST(0::bigint,COALESCE((context#>>'{runtime,total_steps_executed}')::bigint,0)))+1)),updated_at=NOW()
         WHERE id=$1 AND tenant_id=$2 AND state='running' AND claimed_at=$3
         AND NOT EXISTS(SELECT 1 FROM delegation_proxy_instances p WHERE p.instance_id=task_instances.id)
         AND NOT EXISTS(SELECT 1 FROM physical_instance_retirements r WHERE r.instance_id=task_instances.id)
         AND NOT EXISTS(SELECT 1 FROM readonly_instance_history h WHERE h.instance_id=task_instances.id)
         AND NOT EXISTS(SELECT 1 FROM capsule_source_cuts c WHERE c.source_instance_id=task_instances.id AND c.state IN ('captured','sealed'))
         AND NOT EXISTS(SELECT 1 FROM capsule_effect_imports p WHERE p.tenant_id=task_instances.tenant_id AND p.instance_id=task_instances.id AND NOT EXISTS(
             SELECT 1 FROM continuity_executions ce WHERE ce.tenant_id=p.tenant_id AND ce.continuity_id=p.continuity_id AND ce.state IN ('owned','completed') AND ce.record->>'current_instance_id'=task_instances.id::text))
         RETURNING (context#>>'{runtime,total_steps_executed}')::bigint",
    ).bind(instance.into_uuid()).bind(tenant.as_str()).bind(claim).fetch_optional(&mut *tx).await?;
    tx.commit().await?;
    Ok(count.map(|value| u32::try_from(value).unwrap_or(u32::MAX)))
}

/// Serialize absent enrollment and existing owner changes before native rows.
pub(super) async fn lock_ownership_on(
    conn: &mut sqlx::PgConnection,
    tenant: &TenantId,
    instance: InstanceId,
) -> Result<bool, StorageError> {
    // Same absent-namespace lock and owner -> native order as enrollment,
    // handoff and native worker-result integration. Re-read after each lock.
    super::portable_effects::lock_instance_on(&mut *conn, tenant, instance).await?;
    let owners: Vec<serde_json::Value> = sqlx::query_scalar(
        "SELECT ce.record FROM continuity_executions ce WHERE ce.tenant_id=$1 AND (
         ce.record->>'current_instance_id'=$2
         OR EXISTS(SELECT 1 FROM continuity_locations cl WHERE cl.tenant_id=ce.tenant_id AND cl.continuity_id=ce.continuity_id AND cl.instance_id=$3)
         OR EXISTS(SELECT 1 FROM capsule_effect_imports p WHERE p.tenant_id=ce.tenant_id AND p.continuity_id=ce.continuity_id AND p.instance_id=$3))
         ORDER BY ce.continuity_id FOR UPDATE",
    ).bind(tenant.as_str()).bind(instance.to_string()).bind(instance.into_uuid())
     .fetch_all(&mut *conn).await?;
    let had_owner = !owners.is_empty();
    let mut local_owner = false;
    for record in owners {
        let owner: ContinuityExecution = serde_json::from_value(record)?;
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

/// Check native write restrictions only after ownership/native locks and replay.
pub(super) async fn native_writable_on(
    conn: &mut sqlx::PgConnection,
    tenant: &TenantId,
    instance: InstanceId,
) -> Result<bool, StorageError> {
    Ok(sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM task_instances WHERE id=$1 AND tenant_id=$2
         AND NOT EXISTS(SELECT 1 FROM delegation_proxy_instances p WHERE p.instance_id=task_instances.id)
         AND NOT EXISTS(SELECT 1 FROM physical_instance_retirements r WHERE r.instance_id=task_instances.id)
         AND NOT EXISTS(SELECT 1 FROM readonly_instance_history h WHERE h.instance_id=task_instances.id)
         AND NOT EXISTS(SELECT 1 FROM capsule_source_cuts c WHERE c.source_instance_id=task_instances.id AND c.state IN ('captured','sealed'))
         AND NOT EXISTS(SELECT 1 FROM capsule_effect_imports p WHERE p.tenant_id=task_instances.tenant_id AND p.instance_id=task_instances.id AND NOT EXISTS(
             SELECT 1 FROM continuity_executions ce WHERE ce.tenant_id=p.tenant_id AND ce.continuity_id=p.continuity_id AND ce.state IN ('owned','completed') AND ce.record->>'current_instance_id'=task_instances.id::text)))",
    ).bind(instance.into_uuid()).bind(tenant.as_str()).fetch_one(conn).await?)
}
