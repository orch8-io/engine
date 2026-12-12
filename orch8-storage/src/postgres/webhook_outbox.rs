use sqlx::Row;

use orch8_types::error::StorageError;
use orch8_types::webhook_outbox::WebhookOutboxEntry;
use orch8_types::webhook_outbox::WebhookOutboxStatus;

pub(super) fn row_to_entry(row: &sqlx::postgres::PgRow) -> WebhookOutboxEntry {
    WebhookOutboxEntry {
        id: row.get("id"),
        url: row.get("url"),
        event_type: row.get("event_type"),
        instance_id: row.get("instance_id"),
        payload: row.get("payload"),
        attempts: row.get("attempts"),
        last_error: row.get("last_error"),
        created_at: row.get("created_at"),
        delivery_id: row.get("delivery_id"),
        status: WebhookOutboxStatus::parse(row.get::<&str, _>("status")),
        next_attempt_at: row.get("next_attempt_at"),
        claimed_at: row.get("claimed_at"),
    }
}

pub(super) fn insert_query<'a>()
-> sqlx::query::Query<'a, sqlx::Postgres, sqlx::postgres::PgArguments> {
    sqlx::query(
        r"INSERT INTO webhook_outbox
            (id, url, event_type, instance_id, payload, attempts, last_error, created_at, delivery_id, status, next_attempt_at, claimed_at)
          VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)",
    )
}

pub(super) fn bind_entry<'a>(
    q: sqlx::query::Query<'a, sqlx::Postgres, sqlx::postgres::PgArguments>,
    entry: &'a WebhookOutboxEntry,
) -> sqlx::query::Query<'a, sqlx::Postgres, sqlx::postgres::PgArguments> {
    q.bind(entry.id)
        .bind(&entry.url)
        .bind(&entry.event_type)
        .bind(entry.instance_id)
        .bind(&entry.payload)
        .bind(entry.attempts)
        .bind(&entry.last_error)
        .bind(entry.created_at)
        .bind(entry.delivery_id)
        .bind(entry.status.as_str())
        .bind(entry.next_attempt_at)
        .bind(entry.claimed_at)
}

/// Insert an outbox row inside an open transaction (see
/// `instances::conditional_update_state_with_outbox`).
pub(super) async fn park_tx(
    tx: &mut sqlx::PgConnection,
    entry: &WebhookOutboxEntry,
) -> Result<(), StorageError> {
    bind_entry(insert_query(), entry).execute(&mut *tx).await?;
    Ok(())
}
