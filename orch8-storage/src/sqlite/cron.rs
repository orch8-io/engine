use chrono::DateTime;
use chrono::Utc;
use uuid::Uuid;

use orch8_types::cron::CronMigrationSnapshot;
use orch8_types::cron::CronSchedule;
use orch8_types::error::StorageError;
use orch8_types::ids::*;

use super::SqliteStorage;
use super::helpers::begin_immediate;
use super::helpers::parse_ts_opt;
use super::helpers::row_to_cron;
use super::helpers::ts;

pub(super) async fn create_on(
    conn: &mut sqlx::SqliteConnection,
    s: &CronSchedule,
) -> Result<(), StorageError> {
    sqlx::query(
        "INSERT INTO cron_schedules (id,tenant_id,namespace,sequence_id,cron_expr,timezone,enabled,metadata,overlap_policy,skipped_fires,last_skipped_at,next_fire_at,last_triggered_at,created_at,updated_at) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15)"
    )
    .bind(s.id.to_string())
    .bind(s.tenant_id.as_str())
    .bind(s.namespace.as_str())
    .bind(s.sequence_id.into_uuid().to_string())
    .bind(&s.cron_expr)
    .bind(&s.timezone)
    .bind(s.enabled as i32)
    .bind(serde_json::to_string(&s.metadata)?)
    .bind(s.overlap_policy.to_string())
    .bind(s.skipped_fires)
    .bind(s.last_skipped_at.map(ts))
    .bind(s.next_fire_at.map(ts))
    .bind(s.last_triggered_at.map(ts))
    .bind(ts(s.created_at))
    .bind(ts(s.updated_at))
    .execute(conn).await?;
    Ok(())
}

pub(super) async fn get(
    storage: &SqliteStorage,
    id: Uuid,
) -> Result<Option<CronSchedule>, StorageError> {
    let row = sqlx::query("SELECT * FROM cron_schedules WHERE id=?1")
        .bind(id.to_string())
        .fetch_optional(&storage.pool)
        .await?;
    row.as_ref().map(row_to_cron).transpose()
}

pub(super) async fn matches_revision(
    conn: &mut sqlx::SqliteConnection,
    id: Uuid,
    tenant_id: &TenantId,
    revision: &str,
) -> Result<bool, StorageError> {
    let row = sqlx::query("SELECT * FROM cron_schedules WHERE id = ?1 AND tenant_id = ?2")
        .bind(id.to_string())
        .bind(tenant_id.as_str())
        .fetch_optional(conn)
        .await?;
    let schedule = row.as_ref().map(row_to_cron).transpose()?;
    match schedule {
        Some(schedule) => Ok(schedule.configuration_revision()? == revision),
        None => Ok(false),
    }
}

/// Maximum schedules claimed in one tick. After a long outage an unbounded
/// claim would burst-spawn every due schedule at once — the exact thundering
/// herd the missed-fire policy exists to avoid. Stragglers are picked up on
/// subsequent ticks.
const MAX_CLAIM_PER_TICK: i64 = 100;

pub(super) async fn claim_due_inner(
    conn: &mut sqlx::SqliteConnection,
    now_str: &str,
    lease_until_str: &str,
) -> Result<Vec<CronSchedule>, StorageError> {
    // SQLite lacks FOR UPDATE SKIP LOCKED, so claiming runs inside BEGIN
    // IMMEDIATE (see `claim_due` below). One statement: mark the oldest due
    // schedules triggered and return them, instead of the previous
    // SELECT-then-2N-round-trips loop under the write lock.
    //
    // Lease, not a permanent mark — see the Postgres twin: a failed/crashed
    // fire becomes re-claimable once `claimed_until` passes.
    let rows = sqlx::query(
        "UPDATE cron_schedules SET claimed_until = ?3, updated_at = ?1
         WHERE id IN (
             SELECT id FROM cron_schedules
             WHERE enabled = 1 AND next_fire_at <= ?1
               AND (claimed_until IS NULL OR claimed_until < ?1)
             ORDER BY next_fire_at
             LIMIT ?2
         )
         RETURNING *",
    )
    .bind(now_str)
    .bind(MAX_CLAIM_PER_TICK)
    .bind(lease_until_str)
    .fetch_all(&mut *conn)
    .await?;

    rows.iter().map(row_to_cron).collect()
}

impl SqliteStorage {
    /// Disable and snapshot the source schedule under one write lock.
    pub async fn fence_cron_for_cloud_migration(
        &self,
        tenant: &TenantId,
        id: Uuid,
        migration_id: Uuid,
        now: DateTime<Utc>,
    ) -> Result<CronMigrationSnapshot, StorageError> {
        use sqlx::Row as _;
        let mut tx = begin_immediate(&self.pool).await?;
        if let Some(record) = sqlx::query_scalar::<_, String>(
            "SELECT record FROM cron_migration_sources WHERE schedule_id=?1 AND tenant_id=?2",
        )
        .bind(id.to_string())
        .bind(tenant.as_str())
        .fetch_optional(&mut *tx)
        .await?
        {
            let snapshot: CronMigrationSnapshot = serde_json::from_str(&record)?;
            if snapshot.migration_id != migration_id {
                return Err(StorageError::Conflict(
                    "cron schedule is fenced by a different migration".into(),
                ));
            }
            tx.commit().await?;
            return Ok(snapshot);
        }

        let row = sqlx::query("SELECT * FROM cron_schedules WHERE id=?1 AND tenant_id=?2")
            .bind(id.to_string())
            .bind(tenant.as_str())
            .fetch_optional(&mut *tx)
            .await?
            .ok_or_else(|| StorageError::NotFound {
                entity: "cron schedule",
                id: id.to_string(),
            })?;
        if parse_ts_opt(row.try_get("claimed_until")?)?.is_some_and(|until| until >= now) {
            return Err(StorageError::Conflict(
                "cron schedule has an active fire lease".into(),
            ));
        }
        let schedule = row_to_cron(&row)?;
        let epoch = sqlx::query_scalar::<_, i64>(
            "SELECT ownership_epoch FROM cron_migration_imports WHERE schedule_id=?1 AND tenant_id=?2",
        ).bind(id.to_string()).bind(tenant.as_str()).fetch_optional(&mut *tx).await?.unwrap_or(0);
        let mut last_fire_at = schedule.last_triggered_at;
        if let Some(key) = schedule.occurrence_key() {
            let fired: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM task_instances WHERE tenant_id=?1 AND idempotency_key=?2)",
            ).bind(tenant.as_str()).bind(key).fetch_one(&mut *tx).await?;
            if fired {
                last_fire_at = last_fire_at.max(schedule.next_fire_at);
            }
        }
        let snapshot = CronMigrationSnapshot {
            migration_id,
            source_epoch: u64::try_from(epoch)
                .map_err(|_| StorageError::Constraint("invalid cron ownership epoch".into()))?,
            last_fire_at,
            schedule,
        };
        sqlx::query("INSERT INTO cron_migration_sources(schedule_id,tenant_id,migration_id,record) VALUES (?1,?2,?3,?4)")
            .bind(id.to_string()).bind(tenant.as_str()).bind(migration_id.to_string())
            .bind(serde_json::to_string(&snapshot)?).execute(&mut *tx).await?;
        sqlx::query("UPDATE cron_schedules SET enabled=0, claimed_until=NULL WHERE id=?1")
            .bind(id.to_string())
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(snapshot)
    }
}
