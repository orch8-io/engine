//! Optional database notification hints. Instance state is always authoritative.
use crate::StorageError;

/// One backend-scoped subscription. Dropping `recv` must be cancellation safe.
#[async_trait::async_trait]
pub trait SchedulerWakeSubscription: Send {
    /// Wait for a commit hint; callers must re-query durable runnable work.
    async fn recv(&mut self) -> Result<(), StorageError>;
}

#[cfg(feature = "postgres")]
struct PostgresSubscription(sqlx::postgres::PgListener);

#[cfg(feature = "postgres")]
#[async_trait::async_trait]
impl SchedulerWakeSubscription for PostgresSubscription {
    async fn recv(&mut self) -> Result<(), StorageError> {
        self.0
            .try_recv()
            .await?
            .ok_or_else(|| StorageError::Connection("scheduler LISTEN connection lost".into()))?;
        Ok(())
    }
}

#[cfg(feature = "postgres")]
pub(crate) async fn subscribe_postgres(
    pool: &sqlx::PgPool,
) -> Result<Box<dyn SchedulerWakeSubscription>, StorageError> {
    let (channel, search_path): (String, String) = sqlx::query_as(
        "SELECT 'orch8_scheduler_wake_' || md5(current_database() || ':' || current_schema()), current_setting('search_path')",
    )
    .fetch_one(pool)
    .await?;
    // LISTEN holds a lease for its entire lifetime. Give it a separate pool:
    // taking a runtime lease would starve supported one-connection backends.
    // Preserve authentication/TLS/socket options and the schema set by the
    // runtime pool's after_connect hook without copying writer-only settings.
    let listener_pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .min_connections(1)
        .max_lifetime(None)
        .idle_timeout(None)
        .after_connect(move |connection, _| {
            let search_path = search_path.clone();
            Box::pin(async move {
                sqlx::query("SELECT set_config('search_path', $1, false)")
                    .bind(search_path)
                    .execute(connection)
                    .await?;
                Ok(())
            })
        })
        .connect_with((*pool.connect_options()).clone())
        .await?;
    let mut listener = sqlx::postgres::PgListener::connect_with(&listener_pool).await?;
    // Surface disconnections to the supervisor, which rescans durable work
    // after a new LISTEN succeeds; silent reconnect could lose hints.
    listener.eager_reconnect(false);
    listener.listen(&channel).await?;
    Ok(Box::new(PostgresSubscription(listener)))
}
