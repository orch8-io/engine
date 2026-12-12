use uuid::Uuid;

use orch8_types::cron::CronSchedule;
use orch8_types::error::StorageError;
use orch8_types::ids::TenantId;

use super::PostgresStorage;
use super::rows::CronRow;

pub(super) async fn create_on(
    conn: &mut sqlx::PgConnection,
    s: &CronSchedule,
) -> Result<(), StorageError> {
    sqlx::query(
        r"INSERT INTO cron_schedules
            (id, tenant_id, namespace, sequence_id, cron_expr, timezone, enabled,
             metadata, overlap_policy, skipped_fires, last_skipped_at,
             last_triggered_at, next_fire_at, created_at, updated_at)
          VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)",
    )
    .bind(s.id)
    .bind(s.tenant_id.as_str())
    .bind(s.namespace.as_str())
    .bind(s.sequence_id.into_uuid())
    .bind(&s.cron_expr)
    .bind(&s.timezone)
    .bind(s.enabled)
    .bind(&s.metadata)
    .bind(s.overlap_policy.to_string())
    .bind(s.skipped_fires)
    .bind(s.last_skipped_at)
    .bind(s.last_triggered_at)
    .bind(s.next_fire_at)
    .bind(s.created_at)
    .bind(s.updated_at)
    .execute(conn)
    .await?;
    Ok(())
}

pub(super) async fn get(
    store: &PostgresStorage,
    id: Uuid,
) -> Result<Option<CronSchedule>, StorageError> {
    let row = sqlx::query_as::<_, CronRow>(
        r"SELECT id, tenant_id, namespace, sequence_id, cron_expr, timezone, enabled,
                 metadata, overlap_policy, skipped_fires, last_skipped_at,
                 last_triggered_at, next_fire_at, created_at, updated_at
          FROM cron_schedules WHERE id = $1",
    )
    .bind(id)
    .fetch_optional(&store.pool)
    .await?;
    Ok(row.map(CronRow::into_schedule))
}

pub(super) async fn matches_revision(
    conn: &mut sqlx::PgConnection,
    id: Uuid,
    tenant_id: &TenantId,
    revision: &str,
) -> Result<bool, StorageError> {
    let row = sqlx::query_as::<_, CronRow>(
        "SELECT * FROM cron_schedules WHERE id = $1 AND tenant_id = $2 FOR UPDATE",
    )
    .bind(id)
    .bind(tenant_id.as_str())
    .fetch_optional(conn)
    .await?;
    let schedule = row.map(CronRow::into_schedule);
    match schedule {
        Some(schedule) => Ok(schedule.configuration_revision()? == revision),
        None => Ok(false),
    }
}
