use sqlx::AssertSqlSafe;

use uuid::Uuid;

use orch8_types::error::StorageError;

use orch8_types::signal::Signal;

use super::helpers::ts;

/// Canonical INSERT for `signal_inbox`. Shared by [`crate::SignalStore::enqueue_signal`] and
/// [`crate::SignalStore::enqueue_signal_if_active`] so adding a column touches one place.
pub(super) const SIGNAL_INSERT_SQL: &str = "INSERT INTO signal_inbox (id,instance_id,signal_type,payload,delivered,created_at,delivered_at) \
     VALUES (?1,?2,?3,?4,?5,?6,?7)";
pub(super) const SIGNAL_ID_CHUNK_SIZE: usize = 500;

/// Bind a `Signal` to [`SIGNAL_INSERT_SQL`] in canonical column order.
/// Serialization errors surface as [`StorageError::Serialization`] before
/// the query is ever issued.
pub(super) fn bind_signal_insert<'q>(
    q: sqlx::query::Query<'q, sqlx::Sqlite, sqlx::sqlite::SqliteArguments>,
    s: &'q Signal,
) -> Result<sqlx::query::Query<'q, sqlx::Sqlite, sqlx::sqlite::SqliteArguments>, StorageError> {
    Ok(q.bind(s.id.to_string())
        .bind(s.instance_id.into_uuid().to_string())
        .bind(serde_json::to_string(&s.signal_type)?)
        .bind(serde_json::to_string(&s.payload)?)
        .bind(s.delivered as i32)
        .bind(ts(s.created_at))
        .bind(s.delivered_at.map(ts)))
}

pub(super) async fn insert_on<'e>(
    executor: impl sqlx::Executor<'e, Database = sqlx::Sqlite>,
    signal: &Signal,
) -> Result<(), StorageError> {
    bind_signal_insert(sqlx::query(SIGNAL_INSERT_SQL), signal)?
        .execute(executor)
        .await?;
    Ok(())
}

/// First delivery wins; a different instance's signal is never consumed.
pub(super) async fn mark_owned_delivered_on(
    conn: &mut sqlx::SqliteConnection,
    instance_id: orch8_types::ids::InstanceId,
    signal_id: Uuid,
) -> Result<(), StorageError> {
    sqlx::query("UPDATE signal_inbox SET delivered=1, delivered_at=?3 WHERE id=?1 AND instance_id=?2 AND delivered=0")
        .bind(signal_id.to_string()).bind(instance_id.to_string()).bind(ts(chrono::Utc::now()))
        .execute(conn).await?;
    Ok(())
}

/// Idempotent satisfaction delivery, within the matcher's transaction.
pub(super) async fn enqueue_once_on(
    conn: &mut sqlx::SqliteConnection,
    signal: &Signal,
) -> Result<(), StorageError> {
    let signal_type = serde_json::to_string(&signal.signal_type)?;
    let count = bind_signal_insert(
        sqlx::query(AssertSqlSafe(format!(
            "{SIGNAL_INSERT_SQL} ON CONFLICT (id) DO NOTHING"
        ))),
        signal,
    )?
    .execute(&mut *conn)
    .await?
    .rows_affected();
    if count == 0 {
        let same: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM signal_inbox WHERE id=?1 AND instance_id=?2 AND signal_type=?3)")
            .bind(signal.id.to_string()).bind(signal.instance_id.to_string()).bind(&signal_type).fetch_one(conn).await?;
        if !same {
            return Err(StorageError::Constraint(
                "satisfaction signal ID belongs to another message".into(),
            ));
        }
    }
    Ok(())
}
