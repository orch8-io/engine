//! Claim-bound step writes serialize with recovery on the instance row.
use super::SqliteStorage;
use chrono::DateTime;
use chrono::Utc;
use orch8_types::error::StorageError;
use orch8_types::ids::InstanceId;

pub(super) async fn begin(
    store: &SqliteStorage,
    instance_id: InstanceId,
    claim_token: DateTime<Utc>,
) -> Result<Option<sqlx::Transaction<'static, sqlx::Sqlite>>, StorageError> {
    let mut tx = super::helpers::begin_immediate(&store.pool).await?;
    let held: Option<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT id FROM task_instances WHERE id=?1 AND state='running' AND claimed_at=?2 AND NOT EXISTS (SELECT 1 FROM delegation_proxy_instances relay WHERE relay.instance_id=task_instances.id) AND {scope}", scope = super::mobile_execution::ALLOWED)))
    .bind(instance_id.to_string())
    .bind(super::helpers::ts(claim_token))
    .fetch_optional(&mut *tx)
    .await?;
    if held.is_none() {
        tx.rollback().await?;
        return Ok(None);
    }
    Ok(Some(tx))
}

pub(super) async fn cache(
    store: &SqliteStorage,
    instance_id: InstanceId,
    key: &str,
    value: &serde_json::Value,
    claim_token: DateTime<Utc>,
) -> Result<bool, StorageError> {
    let Some(mut tx) = begin(store, instance_id, claim_token).await? else {
        return Ok(false);
    };
    super::kv_state::set_instance_kv_on(&mut tx, instance_id, key, value).await?;
    tx.commit().await?;
    Ok(true)
}

pub(super) async fn delete_kv(
    store: &SqliteStorage,
    instance_id: InstanceId,
    key: &str,
    claim_token: DateTime<Utc>,
) -> Result<bool, StorageError> {
    let Some(mut tx) = begin(store, instance_id, claim_token).await? else {
        return Ok(false);
    };
    sqlx::query("DELETE FROM instance_kv_state WHERE instance_id=?1 AND key=?2")
        .bind(instance_id.to_string())
        .bind(key)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(true)
}

pub(super) async fn externalized(
    store: &SqliteStorage,
    instance_id: InstanceId,
    ref_key: &str,
    payload: &serde_json::Value,
    claim_token: DateTime<Utc>,
) -> Result<bool, StorageError> {
    let Some(mut tx) = begin(store, instance_id, claim_token).await? else {
        return Ok(false);
    };
    super::externalized::save_on(&mut tx, instance_id, ref_key, payload).await?;
    tx.commit().await?;
    Ok(true)
}

pub(super) async fn owns_nodes(
    conn: &mut sqlx::SqliteConnection,
    instance_id: InstanceId,
    node_ids: &[orch8_types::ids::ExecutionNodeId],
) -> Result<bool, StorageError> {
    if node_ids.is_empty() {
        return Ok(true);
    }
    let ids: std::collections::HashSet<_> = node_ids.iter().map(ToString::to_string).collect();
    let expected = ids.len();
    let mut query =
        sqlx::QueryBuilder::new("SELECT COUNT(*) FROM execution_tree WHERE instance_id=");
    query
        .push_bind(instance_id.to_string())
        .push(" AND id IN (");
    let mut values = query.separated(",");
    for id in ids {
        values.push_bind(id);
    }
    values.push_unseparated(")");
    let count: i64 = query.build_query_scalar().fetch_one(conn).await?;
    Ok(usize::try_from(count).ok() == Some(expected))
}

pub(super) async fn delete_receipts(
    store: &SqliteStorage,
    tenant: &orch8_types::ids::TenantId,
    id: InstanceId,
    blocks: &[orch8_types::ids::BlockId],
    token: DateTime<Utc>,
) -> Result<Option<u64>, StorageError> {
    let Some(mut tx) = begin(store, id, token).await? else {
        return Ok(None);
    };
    let count =
        super::continuity::delete_receipts_for_blocks_on(&mut tx, tenant, id, blocks).await?;
    tx.commit().await?;
    Ok(Some(count))
}
pub(super) async fn retire_effect_attempts(
    store: &SqliteStorage,
    tenant: &orch8_types::ids::TenantId,
    id: InstanceId,
    blocks: &[orch8_types::ids::BlockId],
    token: DateTime<Utc>,
) -> Result<Option<u64>, StorageError> {
    let Some(mut tx) = begin(store, id, token).await? else {
        return Ok(None);
    };
    let count = super::effect_attempt::retire_on(&mut tx, tenant, id, blocks, false).await?;
    tx.commit().await?;
    Ok(Some(count))
}

pub(super) async fn retire_composite_retry_effects(
    store: &SqliteStorage,
    tenant: &orch8_types::ids::TenantId,
    id: InstanceId,
    blocks: &[orch8_types::ids::BlockId],
    token: DateTime<Utc>,
) -> Result<crate::ClaimedRead<Option<orch8_types::continuity::EffectReceipt>>, StorageError> {
    let Some(mut tx) = begin(store, id, token).await? else {
        return Ok(crate::ClaimedRead::Lost);
    };
    for block in blocks {
        let unresolved: Option<String> = sqlx::query_scalar(
            "SELECT e.record FROM effect_receipts e
             WHERE e.tenant_id=?1 AND e.state IN ('dispatched','unknown')
               AND json_extract(e.record,'$.block_id')=?3
               AND (e.instance_id=?2 OR EXISTS (
                   SELECT 1 FROM continuity_locations l WHERE l.tenant_id=e.tenant_id
                     AND l.instance_id=?2 AND l.continuity_id=e.continuity_id
               ))
             ORDER BY e.created_at, e.id LIMIT 1",
        )
        .bind(tenant.as_str())
        .bind(id.to_string())
        .bind(block.as_str())
        .fetch_optional(&mut *tx)
        .await?;
        if let Some(record) = unresolved {
            let receipt = super::continuity::decode(&record)?;
            tx.rollback().await?;
            return Ok(crate::ClaimedRead::Value(Some(receipt)));
        }
    }
    super::effect_attempt::retire_on(&mut tx, tenant, id, blocks, true).await?;
    tx.commit().await?;
    Ok(crate::ClaimedRead::Value(None))
}

pub(super) async fn same_child_scope(
    conn: &mut sqlx::SqliteConnection,
    parent_id: InstanceId,
    child: &orch8_types::instance::TaskInstance,
) -> Result<bool, StorageError> {
    if child.parent_instance_id != Some(parent_id) || child.id == parent_id {
        return Ok(false);
    }
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM task_instances WHERE id=?1 AND tenant_id=?2 AND namespace=?3 AND sub_tenant IS ?4")
        .bind(parent_id.to_string())
        .bind(child.tenant_id.as_str())
        .bind(child.namespace.as_str())
        .bind(child.sub_tenant.as_deref())
        .fetch_one(&mut *conn).await?;
    Ok(count == 1)
}

pub(super) async fn require_tenant(
    conn: &mut sqlx::SqliteConnection,
    instance_id: InstanceId,
    tenant_id: &str,
) -> Result<(), StorageError> {
    let actual: String = sqlx::query_scalar("SELECT tenant_id FROM task_instances WHERE id=?1")
        .bind(instance_id.to_string())
        .fetch_one(conn)
        .await?;
    if actual != tenant_id {
        return Err(StorageError::Constraint(
            "registration tenant differs from instance tenant".into(),
        ));
    }
    Ok(())
}

pub(super) async fn federation_call(
    store: &SqliteStorage,
    call: &orch8_types::federation::FederationCall,
    claim_token: DateTime<Utc>,
) -> Result<Option<bool>, StorageError> {
    let Some(mut tx) = begin(store, call.instance_id, claim_token).await? else {
        return Ok(None);
    };
    require_tenant(&mut tx, call.instance_id, call.tenant_id.as_str()).await?;
    let inserted = super::federation::create_call_on(&mut tx, call).await?;
    tx.commit().await?;
    Ok(Some(inserted))
}
