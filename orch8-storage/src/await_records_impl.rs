// Shared transaction SQL; per-backend adapters retain explicit encoding/locking.
use orch8_types::{
    await_record::{AwaitMutation, AwaitRecord, AwaitStatus},
    error::StorageError,
    ids::{BlockId, InstanceId, TenantId},
    instance::TaskInstance,
};

fn status_name(status: AwaitStatus) -> &'static str {
    match status {
        AwaitStatus::Pending => "pending",
        AwaitStatus::Resolved => "resolved",
        AwaitStatus::TimedOut => "timed_out",
        AwaitStatus::Cancelled => "cancelled",
    }
}

pub(super) async fn current(
    store: &Store,
    tenant: &TenantId,
    instance: InstanceId,
    block: &BlockId,
) -> Result<Option<AwaitRecord>, StorageError> {
    let row: Option<(DbJson,)> = sqlx::query_as(sqlx::AssertSqlSafe(sql("SELECT a.record FROM instance_awaits a JOIN task_instances i ON i.id=a.instance_id AND i.tenant_id=a.tenant_id WHERE a.tenant_id=?1 AND a.instance_id=?2 AND a.block_id=?3 ORDER BY a.generation DESC LIMIT 1")))
        .bind(tenant.as_str()).bind(db_id(instance.into_uuid())).bind(block.as_str()).fetch_optional(&store.pool).await?;
    row.map(|(value,)| decode(value)).transpose()
}

pub(super) async fn apply_on(
    tx: &mut Tx<'_>,
    instance: &TaskInstance,
    mutation: &AwaitMutation,
) -> Result<(), StorageError> {
    match mutation {
        AwaitMutation::Register(record) => {
            if record.instance_id != instance.id
                || record.tenant_id != instance.tenant_id
                || instance.context.runtime.run_id.as_deref() != Some(record.run_id.as_str())
                || record.generation == 0
                || record.generation > i64::MAX as u64
                || record.status != AwaitStatus::Pending
                || record.run_id.len() > 512
                || record.activation_id.is_empty()
                || record.activation_id.len() > 512
                || record.block_id.as_str().len() > 512
                || record.resolved_at.is_some()
                || record.signal_id.is_some()
            {
                return Err(StorageError::Constraint(
                    "invalid await registration scope or bounds".into(),
                ));
            }
            let prior: Option<(DbJson,)> = sqlx::query_as(sqlx::AssertSqlSafe(sql("SELECT record FROM instance_awaits WHERE tenant_id=?1 AND instance_id=?2 AND block_id=?3 ORDER BY generation DESC LIMIT 1")))
                .bind(instance.tenant_id.as_str()).bind(db_id(instance.id.into_uuid())).bind(record.block_id.as_str()).fetch_optional(&mut **tx).await?;
            if let Some((prior,)) = prior {
                let prior = decode(prior)?;
                if prior == *record {
                    return Ok(());
                }
                if prior.run_id == record.run_id && prior.activation_id == record.activation_id {
                    return Err(StorageError::Conflict(
                        "await activation already registered".into(),
                    ));
                }
                if prior.generation.checked_add(1) != Some(record.generation) {
                    return Err(StorageError::Conflict("await generation changed".into()));
                }
                if prior.status == AwaitStatus::Pending {
                    cancel_record_on(tx, prior).await?;
                }
            } else if record.generation != 1 {
                return Err(StorageError::Conflict(
                    "first await generation must be one".into(),
                ));
            }
            sqlx::query(sqlx::AssertSqlSafe(sql("INSERT INTO instance_awaits(id,tenant_id,instance_id,run_id,block_id,activation_id,generation,status,deadline_at,record) VALUES(?1,?2,?3,?4,?5,?6,?7,'pending',?8,?9)")))
                .bind(db_id(record.id)).bind(record.tenant_id.as_str()).bind(db_id(record.instance_id.into_uuid())).bind(&record.run_id).bind(record.block_id.as_str()).bind(&record.activation_id)
                .bind(i64::try_from(record.generation).map_err(|_| StorageError::Constraint("await generation exceeds range".into()))?).bind(record.deadline_at.map(db_time)).bind(encode(record)?).execute(&mut **tx).await?;
        }
        AwaitMutation::Resolve {
            id,
            generation,
            status,
            signal_id,
            resolved_at,
        } => {
            let row: Option<(DbJson,)> = sqlx::query_as(sqlx::AssertSqlSafe(sql("SELECT record FROM instance_awaits WHERE id=?1 AND tenant_id=?2 AND instance_id=?3")))
                .bind(db_id(*id)).bind(instance.tenant_id.as_str()).bind(db_id(instance.id.into_uuid())).fetch_optional(&mut **tx).await?;
            let mut record = row
                .map(|(value,)| decode(value))
                .transpose()?
                .ok_or_else(|| StorageError::Conflict("await is absent or hidden".into()))?;
            if record.generation != *generation
                || record.run_id != instance.context.runtime.run_id.as_deref().unwrap_or("")
                || record.status != AwaitStatus::Pending
                || *status == AwaitStatus::Pending
                || (*status == AwaitStatus::Resolved
                    && record
                        .deadline_at
                        .is_some_and(|deadline| *resolved_at > deadline))
            {
                return Err(StorageError::Conflict(
                    "await generation expired or already resolved".into(),
                ));
            }
            if let Some(signal) = signal_id {
                let changed = sqlx::query(sqlx::AssertSqlSafe(sql("UPDATE signal_inbox SET delivered=?3,delivered_at=?4 WHERE id=?1 AND instance_id=?2 AND delivered=?5")))
                    .bind(db_id(*signal)).bind(db_id(instance.id.into_uuid())).bind(true).bind(db_time(*resolved_at)).bind(false).execute(&mut **tx).await?.rows_affected();
                if changed != 1 {
                    return Err(StorageError::Conflict(
                        "await response signal already consumed".into(),
                    ));
                }
            }
            record.status = *status;
            record.signal_id = *signal_id;
            record.resolved_at = Some(*resolved_at);
            update_on(tx, &record).await?;
        }
    }
    Ok(())
}

async fn update_on(tx: &mut Tx<'_>, record: &AwaitRecord) -> Result<(), StorageError> {
    sqlx::query(sqlx::AssertSqlSafe(sql(
        "UPDATE instance_awaits SET status=?2,record=?3 WHERE id=?1",
    )))
    .bind(db_id(record.id))
    .bind(status_name(record.status))
    .bind(encode(record)?)
    .execute(&mut **tx)
    .await?;
    Ok(())
}
async fn cancel_record_on(tx: &mut Tx<'_>, mut record: AwaitRecord) -> Result<(), StorageError> {
    record.status = AwaitStatus::Cancelled;
    record.resolved_at = Some(chrono::Utc::now());
    update_on(tx, &record).await
}

pub(super) async fn cancel_on(tx: &mut Tx<'_>, instance: InstanceId) -> Result<(), StorageError> {
    let rows: Vec<(DbJson,)> = sqlx::query_as(sqlx::AssertSqlSafe(sql(
        "SELECT record FROM instance_awaits WHERE instance_id=?1 AND status='pending'",
    )))
    .bind(db_id(instance.into_uuid()))
    .fetch_all(&mut **tx)
    .await?;
    for (value,) in rows {
        cancel_record_on(tx, decode(value)?).await?;
    }
    Ok(())
}
