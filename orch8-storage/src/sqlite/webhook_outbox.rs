use sqlx::Row;
use uuid::Uuid;

use orch8_types::error::StorageError;
use orch8_types::webhook_outbox::WebhookOutboxEntry;
use orch8_types::webhook_outbox::WebhookOutboxStatus;

use super::helpers::parse_ts;
use super::helpers::ts;

pub(super) fn row_to_entry(
    row: &sqlx::sqlite::SqliteRow,
) -> Result<WebhookOutboxEntry, StorageError> {
    let payload_str: String = row.get("payload");
    let instance_id: Option<String> = row.get("instance_id");
    let next_attempt_at: Option<String> = row.get("next_attempt_at");
    let claimed_at: Option<String> = row.get("claimed_at");
    Ok(WebhookOutboxEntry {
        id: Uuid::parse_str(row.get::<&str, _>("id"))
            .map_err(|e| StorageError::Query(e.to_string()))?,
        url: row.get("url"),
        event_type: row.get("event_type"),
        instance_id: instance_id.as_deref().and_then(|s| Uuid::parse_str(s).ok()),
        payload: serde_json::from_str(&payload_str)?,
        attempts: row.get("attempts"),
        last_error: row.get("last_error"),
        created_at: parse_ts(row.get::<&str, _>("created_at"))?,
        delivery_id: row
            .get::<Option<String>, _>("delivery_id")
            .as_deref()
            .and_then(|s| Uuid::parse_str(s).ok()),
        status: WebhookOutboxStatus::parse(row.get::<&str, _>("status")),
        next_attempt_at: next_attempt_at.as_deref().map(parse_ts).transpose()?,
        claimed_at: claimed_at.as_deref().map(parse_ts).transpose()?,
    })
}

pub(super) fn insert_query<'a>()
-> sqlx::query::Query<'a, sqlx::Sqlite, sqlx::sqlite::SqliteArguments> {
    sqlx::query(
        "INSERT INTO webhook_outbox (id, url, event_type, instance_id, payload, attempts, last_error, created_at, delivery_id, status, next_attempt_at, claimed_at) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)",
    )
}

pub(super) fn bind_entry<'a>(
    q: sqlx::query::Query<'a, sqlx::Sqlite, sqlx::sqlite::SqliteArguments>,
    entry: &'a WebhookOutboxEntry,
    payload: &'a str,
) -> sqlx::query::Query<'a, sqlx::Sqlite, sqlx::sqlite::SqliteArguments> {
    q.bind(entry.id.to_string())
        .bind(&entry.url)
        .bind(&entry.event_type)
        .bind(entry.instance_id.map(|u| u.to_string()))
        .bind(payload)
        .bind(entry.attempts)
        .bind(&entry.last_error)
        .bind(ts(entry.created_at))
        .bind(entry.delivery_id.map(|u| u.to_string()))
        .bind(entry.status.as_str())
        .bind(entry.next_attempt_at.map(ts))
        .bind(entry.claimed_at.map(ts))
}

/// Insert an outbox row inside an open transaction (see
/// `instances::conditional_update_state_with_outbox`).
pub(super) async fn park_tx(
    tx: &mut sqlx::SqliteConnection,
    entry: &WebhookOutboxEntry,
) -> Result<(), StorageError> {
    let payload = serde_json::to_string(&entry.payload)?;
    bind_entry(insert_query(), entry, &payload)
        .execute(&mut *tx)
        .await?;
    Ok(())
}
