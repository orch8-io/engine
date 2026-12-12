use sqlx::AssertSqlSafe;

use uuid::Uuid;

use orch8_types::error::StorageError;

use orch8_types::signal::Signal;

/// Canonical INSERT for `signal_inbox`. Shared by [`crate::SignalStore::enqueue_signal`] and
/// [`crate::SignalStore::enqueue_signal_if_active`] so adding a column touches one place.
pub(super) const SIGNAL_INSERT_SQL: &str = r"
    INSERT INTO signal_inbox
        (id, instance_id, signal_type, payload, delivered, created_at, delivered_at)
    VALUES ($1, $2, $3, $4, $5, $6, $7)
";

/// Bind a `Signal` to [`SIGNAL_INSERT_SQL`] in canonical column order.
/// Serializes `signal_type` up front so the returned `Query` borrows only
/// from the provided `String` slot.
pub(super) fn bind_signal_insert<'q>(
    q: sqlx::query::Query<'q, sqlx::Postgres, sqlx::postgres::PgArguments>,
    s: &'q Signal,
    signal_type_str: &'q str,
) -> sqlx::query::Query<'q, sqlx::Postgres, sqlx::postgres::PgArguments> {
    q.bind(s.id)
        .bind(s.instance_id.into_uuid())
        .bind(signal_type_str)
        .bind(&s.payload)
        .bind(s.delivered)
        .bind(s.created_at)
        .bind(s.delivered_at)
}

pub(super) async fn insert_on<'e>(
    executor: impl sqlx::Executor<'e, Database = sqlx::Postgres>,
    signal: &Signal,
) -> Result<(), StorageError> {
    let signal_type_str = signal.signal_type.to_string();
    bind_signal_insert(sqlx::query(SIGNAL_INSERT_SQL), signal, &signal_type_str)
        .execute(executor)
        .await?;
    Ok(())
}

/// First delivery wins; a different instance's signal is never consumed.
pub(super) async fn mark_owned_delivered_on(
    conn: &mut sqlx::PgConnection,
    instance_id: orch8_types::ids::InstanceId,
    signal_id: Uuid,
) -> Result<(), StorageError> {
    sqlx::query("UPDATE signal_inbox SET delivered=TRUE, delivered_at=NOW() WHERE id=$1 AND instance_id=$2 AND delivered=FALSE")
        .bind(signal_id).bind(instance_id.into_uuid())
        .execute(conn).await?;
    Ok(())
}

/// Idempotent satisfaction delivery, within the matcher's transaction.
pub(super) async fn enqueue_once_on(
    conn: &mut sqlx::PgConnection,
    signal: &Signal,
) -> Result<(), StorageError> {
    let signal_type = signal.signal_type.to_string();
    let count = bind_signal_insert(
        sqlx::query(AssertSqlSafe(format!(
            "{SIGNAL_INSERT_SQL} ON CONFLICT (id) DO NOTHING"
        ))),
        signal,
        &signal_type,
    )
    .execute(&mut *conn)
    .await?
    .rows_affected();
    if count == 0 {
        let same: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM signal_inbox WHERE id=$1 AND instance_id=$2 AND signal_type=$3)")
            .bind(signal.id).bind(signal.instance_id.into_uuid()).bind(&signal_type).fetch_one(conn).await?;
        if !same {
            return Err(StorageError::Constraint(
                "satisfaction signal ID belongs to another message".into(),
            ));
        }
    }
    Ok(())
}
