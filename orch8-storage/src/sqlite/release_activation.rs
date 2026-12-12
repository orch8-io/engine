use super::SqliteStorage;
use crate::{
    StorageError,
    release_activation::{GUARDED_TABLES, WRITER_PROTOCOL},
};

/// Connection-local proof, installed on every physical current-version worker.
/// An old SQLite connection cannot manufacture it with shared PRAGMA state.
pub(super) async fn install_collation(
    connection: &mut sqlx::SqliteConnection,
) -> Result<(), sqlx::Error> {
    connection
        .lock_handle()
        .await?
        .create_collation("__orch8_writer_protocol_v1", str::cmp)?;
    Ok(())
}

fn owns_upgrade(store: &SqliteStorage) -> bool {
    store
        .recovery_owner
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .is_some()
}
async fn exists(store: &SqliteStorage, table: &str) -> Result<bool, StorageError> {
    Ok(sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
    )
    .bind(table)
    .fetch_one(&store.pool)
    .await?)
}

/// Refuse an unowned populated legacy file before modifying its schema.
pub(super) async fn preflight_existing(store: &SqliteStorage) -> Result<bool, StorageError> {
    if exists(store, "engine_release_activation").await? {
        let active: Option<(bool, i64)> = sqlx::query_as(
            "SELECT active,min_writer_protocol FROM engine_release_activation WHERE singleton=1",
        )
        .fetch_optional(&store.pool)
        .await?;
        if active == Some((true, i64::from(WRITER_PROTOCOL))) {
            return Ok(false);
        }
    }
    let legacy_schema = exists(store, "task_instances").await?;
    let legacy_nodes = if exists(store, "cluster_nodes").await? {
        sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM cluster_nodes WHERE status<>'stopped')",
        )
        .fetch_one(&store.pool)
        .await?
    } else {
        false
    };
    if legacy_nodes {
        return Err(StorageError::Conflict("SQLite release upgrade refused: cluster nodes are not explicitly stopped; drain/stop the old executor before upgrading".into()));
    }
    if legacy_schema && !owns_upgrade(store) {
        return Err(StorageError::Conflict("populated SQLite release upgrade requires exclusive stable .orch8-owner authority; reopen with file_server_owned/file_mobile_owned after stopping every old executor".into()));
    }
    Ok(!legacy_schema)
}

pub(super) async fn require(store: &SqliteStorage) -> Result<(), StorageError> {
    let active: Option<(bool, i64)> = sqlx::query_as(
        "SELECT active,min_writer_protocol FROM engine_release_activation WHERE singleton=1",
    )
    .fetch_optional(&store.pool)
    .await?;
    if active != Some((true, i64::from(WRITER_PROTOCOL))) {
        return Err(crate::release_activation::inactive());
    }
    Ok(())
}

pub(super) async fn initialize(
    store: &SqliteStorage,
    fresh_schema: bool,
) -> Result<(), StorageError> {
    // All schema/backfill writes have completed before installing the floor.
    let mut tx = super::helpers::begin_immediate(&store.pool).await?;
    let fresh = fresh_schema
        && !sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM task_instances) OR EXISTS(SELECT 1 FROM cluster_nodes)",
        )
        .fetch_one(&mut *tx)
        .await?;
    sqlx::query("INSERT OR IGNORE INTO engine_release_activation(singleton,min_writer_protocol,active,activated_at) VALUES(1,1,?1,CASE WHEN ?1 THEN strftime('%Y-%m-%dT%H:%M:%fZ','now') ELSE NULL END)")
        .bind(fresh).execute(&mut *tx).await?;
    for table in GUARDED_TABLES {
        for operation in ["INSERT", "UPDATE", "DELETE"] {
            let name = format!(
                "release_writer_{}_{}",
                table,
                operation.to_ascii_lowercase()
            );
            let guard = format!(
                "CREATE TRIGGER IF NOT EXISTS {name} BEFORE {operation} ON {table} WHEN EXISTS(SELECT 1 FROM engine_release_activation WHERE singleton=1 AND active=1) BEGIN SELECT CASE WHEN ('writer-v1' COLLATE __orch8_writer_protocol_v1) <> 'writer-v1' THEN RAISE(ABORT,'writer protocol 1 required') END; END;"
            );
            sqlx::query(sqlx::AssertSqlSafe(guard))
                .execute(&mut *tx)
                .await?;
        }
    }
    sqlx::raw_sql("CREATE TRIGGER IF NOT EXISTS protect_release_activation_update BEFORE UPDATE ON engine_release_activation BEGIN SELECT CASE WHEN ('writer-v1' COLLATE __orch8_writer_protocol_v1) <> 'writer-v1' OR (OLD.active=1 AND NEW.active<>1) THEN RAISE(ABORT,'release activation cannot be downgraded') END; END; CREATE TRIGGER IF NOT EXISTS protect_release_activation_delete BEFORE DELETE ON engine_release_activation BEGIN SELECT RAISE(ABORT,'release activation cannot be deleted'); END;")
        .execute(&mut *tx).await?;
    tx.commit().await?;
    activate(store).await
}

pub(super) async fn activate(store: &SqliteStorage) -> Result<(), StorageError> {
    preflight_existing(store).await?;
    let mut tx = super::helpers::begin_immediate(&store.pool).await?;
    let active: Option<(bool, i64)> = sqlx::query_as(
        "SELECT active,min_writer_protocol FROM engine_release_activation WHERE singleton=1",
    )
    .fetch_optional(&mut *tx)
    .await?;
    if active == Some((true, i64::from(WRITER_PROTOCOL))) {
        tx.commit().await?;
        return Ok(());
    }
    if active != Some((false, i64::from(WRITER_PROTOCOL))) {
        return Err(crate::release_activation::inactive());
    }
    let legacy_nodes: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM cluster_nodes WHERE status<>'stopped')")
            .fetch_one(&mut *tx)
            .await?;
    if legacy_nodes {
        return Err(StorageError::Conflict(
            "SQLite activation refused: non-stopped cluster nodes remain".into(),
        ));
    }
    sqlx::query("UPDATE terminal_intents SET status='ambiguous',claim_token=NULL,lease_until=NULL WHERE status IN ('pending','claimed')").execute(&mut *tx).await?;
    sqlx::query("UPDATE engine_release_activation SET active=1,activated_at=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE singleton=1").execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(())
}
