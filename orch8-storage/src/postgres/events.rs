//! Durable event correlation storage — `PostgreSQL`.

use sqlx::AssertSqlSafe;
use std::str::FromStr;

use sqlx::Row;
use uuid::Uuid;

use orch8_types::error::StorageError;
use orch8_types::event_correlation::EventEnvelope;
use orch8_types::event_correlation::EventStatus;
use orch8_types::event_correlation::EventWait;
use orch8_types::event_correlation::WaitStatus;
use orch8_types::ids::InstanceId;

use super::PostgresStorage;

pub(super) fn row_to_event(row: &sqlx::postgres::PgRow) -> Result<EventEnvelope, StorageError> {
    let status: String = row.get("status");
    Ok(EventEnvelope {
        id: row.get("id"),
        tenant_id: row.get("tenant_id"),
        event_name: row.get("event_name"),
        producer_event_id: row.get("producer_event_id"),
        correlation_key: row.get("correlation_key"),
        payload: row.get("payload"),
        status: EventStatus::from_str(&status).map_err(StorageError::Query)?,
        consumed_by: row.get("consumed_by"),
        received_at: row.get("received_at"),
    })
}

pub(super) fn row_to_wait(row: &sqlx::postgres::PgRow) -> Result<EventWait, StorageError> {
    let status: String = row.get("status");
    Ok(EventWait {
        id: row.get("id"),
        tenant_id: row.get("tenant_id"),
        instance_id: row.get("instance_id"),
        block_id: row.get("block_id"),
        event_names: serde_json::from_value(row.get("event_names"))?,
        correlation_key: row.get("correlation_key"),
        join_mode: serde_json::from_value(row.get("join_mode"))?,
        status: WaitStatus::from_str(&status).map_err(StorageError::Query)?,
        matched_names: serde_json::from_value(row.get("matched_names"))?,
        matched_event_ids: serde_json::from_value(row.get("matched_event_ids"))?,
        created_at: row.get("created_at"),
    })
}

pub(super) const EVENT_COLUMNS: &str = "id, tenant_id, event_name, producer_event_id, correlation_key, \
     payload, status, consumed_by, received_at";
pub(super) const WAIT_COLUMNS: &str = "id, tenant_id, instance_id, block_id, event_names, correlation_key, \
     join_mode, status, matched_names, matched_event_ids, created_at";

pub(super) async fn list(
    store: &PostgresStorage,
    tenant_id: &str,
    status: Option<EventStatus>,
    limit: u32,
    offset: u32,
) -> Result<Vec<EventEnvelope>, StorageError> {
    let rows = sqlx::query(AssertSqlSafe(format!(
        "SELECT {EVENT_COLUMNS} FROM event_inbox
         WHERE tenant_id = $1 AND ($2::text IS NULL OR status = $2)
         ORDER BY received_at DESC, id DESC LIMIT $3 OFFSET $4"
    )))
    .bind(tenant_id)
    .bind(status.map(EventStatus::as_str))
    .bind(i64::from(limit))
    .bind(i64::from(offset))
    .fetch_all(&store.pool)
    .await?;
    rows.iter().map(row_to_event).collect()
}

const WAIT_INSERT_SQL: &str = r"INSERT INTO event_waits
            (id, tenant_id, instance_id, block_id, event_names, correlation_key, join_mode,
             status, matched_names, matched_event_ids, created_at)
          VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
          ";
const WAIT_REPLACE_SQL: &str = r"ON CONFLICT (instance_id, block_id) DO UPDATE SET
            event_names = EXCLUDED.event_names,
            correlation_key = EXCLUDED.correlation_key,
            join_mode = EXCLUDED.join_mode,
            status = EXCLUDED.status,
            matched_names = EXCLUDED.matched_names,
            matched_event_ids = EXCLUDED.matched_event_ids";

pub(super) async fn upsert_wait_on(
    conn: &mut sqlx::PgConnection,
    w: &EventWait,
) -> Result<(), StorageError> {
    write_wait_on(conn, w, true).await
}

async fn write_wait_on(
    conn: &mut sqlx::PgConnection,
    w: &EventWait,
    replace: bool,
) -> Result<(), StorageError> {
    let conflict = if replace {
        WAIT_REPLACE_SQL
    } else {
        "ON CONFLICT (instance_id, block_id) DO NOTHING"
    };
    sqlx::query(AssertSqlSafe(format!("{WAIT_INSERT_SQL}{conflict}")))
        .bind(w.id)
        .bind(&w.tenant_id)
        .bind(w.instance_id)
        .bind(&w.block_id)
        .bind(serde_json::to_value(&w.event_names)?)
        .bind(&w.correlation_key)
        .bind(serde_json::to_value(w.join_mode)?)
        .bind(w.status.as_str())
        .bind(serde_json::to_value(&w.matched_names)?)
        .bind(serde_json::to_value(&w.matched_event_ids)?)
        .bind(w.created_at)
        .execute(conn)
        .await?;
    Ok(())
}

pub(super) async fn update_wait_on(
    conn: &mut sqlx::PgConnection,
    w: &EventWait,
    expected: WaitStatus,
    expected_matched: &[uuid::Uuid],
) -> Result<bool, StorageError> {
    let result = sqlx::query(
        r"UPDATE event_waits SET status = $2, matched_names = $3, matched_event_ids = $4
          WHERE id = $1 AND status = $5 AND matched_event_ids = $6",
    )
    .bind(w.id)
    .bind(w.status.as_str())
    .bind(serde_json::to_value(&w.matched_names)?)
    .bind(serde_json::to_value(&w.matched_event_ids)?)
    .bind(expected.as_str())
    .bind(serde_json::to_value(expected_matched)?)
    .execute(conn)
    .await?;
    Ok(result.rows_affected() == 1)
}

pub(super) async fn delete_waits_on(
    conn: &mut sqlx::PgConnection,
    instance_id: InstanceId,
    blocks: &[String],
) -> Result<u64, StorageError> {
    if blocks.is_empty() {
        return Ok(0);
    }
    Ok(
        sqlx::query("DELETE FROM event_waits WHERE instance_id=$1 AND block_id=ANY($2)")
            .bind(instance_id.into_uuid())
            .bind(blocks)
            .execute(conn)
            .await?
            .rows_affected(),
    )
}

// Parent -> registration -> inbox is the shared lock order for registration,
// matching and claimed iteration reset. Explicit helpers may have no parent.
pub(super) async fn lock_parent(
    conn: &mut sqlx::PgConnection,
    wait: &EventWait,
) -> Result<bool, StorageError> {
    let instance_id = InstanceId::from_uuid(wait.instance_id);
    let row: Option<(String, String)> =
        sqlx::query_as("SELECT tenant_id, state FROM task_instances WHERE id=$1 FOR UPDATE")
            .bind(instance_id.into_uuid())
            .fetch_optional(conn)
            .await?;
    let Some((tenant, state)) = row else {
        return Ok(false);
    };
    if tenant != wait.tenant_id {
        return Err(StorageError::Constraint(
            "event wait tenant differs from parent".into(),
        ));
    }
    let state =
        orch8_types::instance::InstanceState::from_str(&state).map_err(StorageError::Query)?;
    Ok(!state.is_terminal())
}

pub(super) async fn locked_wait(
    conn: &mut sqlx::PgConnection,
    wait: &EventWait,
) -> Result<Option<EventWait>, StorageError> {
    let row = sqlx::query(AssertSqlSafe(format!(
        "SELECT {WAIT_COLUMNS} FROM event_waits WHERE instance_id=$1 AND block_id=$2 FOR UPDATE"
    )))
    .bind(wait.instance_id)
    .bind(&wait.block_id)
    .fetch_optional(conn)
    .await?;
    row.as_ref().map(row_to_wait).transpose()
}

pub(super) async fn register_wait_on(
    conn: &mut sqlx::PgConnection,
    wait: &EventWait,
) -> Result<EventWait, StorageError> {
    lock_parent(conn, wait).await?;
    let existing = if let Some(existing) = locked_wait(conn, wait).await? {
        existing
    } else {
        // The unique insert also serializes parentless explicit callers.
        write_wait_on(conn, wait, false).await?;
        locked_wait(conn, wait)
            .await?
            .ok_or_else(|| StorageError::Conflict("event registration disappeared".into()))?
    };
    if existing.tenant_id != wait.tenant_id {
        return Err(StorageError::Constraint(
            "event registration belongs to another tenant".into(),
        ));
    }
    if existing.status == WaitStatus::Satisfied {
        return Ok(existing);
    }
    let mut refreshed = wait.clone();
    refreshed.id = existing.id;
    refreshed.created_at = existing.created_at;
    refreshed.matched_names = existing.matched_names;
    refreshed.matched_event_ids = existing.matched_event_ids;
    upsert_wait_on(conn, &refreshed).await?;
    Ok(refreshed)
}

pub(super) async fn record_candidate(
    conn: &mut sqlx::PgConnection,
    wait: &mut EventWait,
    event_id: Uuid,
) -> Result<bool, StorageError> {
    let row = sqlx::query(AssertSqlSafe(format!(
        "SELECT {EVENT_COLUMNS} FROM event_inbox WHERE id=$1 FOR UPDATE"
    )))
    .bind(event_id)
    .fetch_optional(&mut *conn)
    .await?;
    let Some(row) = row else {
        return Ok(false);
    };
    let event = row_to_event(&row)?;
    if event.status != EventStatus::Pending
        || event.tenant_id != wait.tenant_id
        || event.correlation_key != wait.correlation_key
        || !wait.record_match(&event)
    {
        return Ok(false);
    }
    let count = sqlx::query(
        "UPDATE event_inbox SET status='consumed', consumed_by=$2 WHERE id=$1 AND status='pending'",
    )
    .bind(event_id)
    .bind(wait.instance_id)
    .execute(conn)
    .await?
    .rows_affected();
    if count != 1 {
        return Err(StorageError::Conflict(
            "locked event changed during matching".into(),
        ));
    }
    Ok(true)
}
