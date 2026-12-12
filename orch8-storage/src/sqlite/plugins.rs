use orch8_types::error::StorageError;

use super::SqliteStorage;

pub(super) async fn reconcile_tenant_key(store: &SqliteStorage) -> Result<(), StorageError> {
    let mut tx = super::helpers::begin_immediate(&store.pool).await?;
    let tenant_is_key: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('plugins') WHERE name = 'tenant_id' AND pk = 1)",
    ).fetch_one(&mut *tx).await?;
    if !tenant_is_key {
        sqlx::raw_sql(r"
            CREATE TABLE orch8_plugins_v79 (
                name TEXT NOT NULL,
                plugin_type TEXT NOT NULL DEFAULT 'wasm',
                source TEXT NOT NULL,
                tenant_id TEXT NOT NULL DEFAULT '',
                enabled INTEGER NOT NULL DEFAULT 1 CHECK(enabled IN (0, 1)),
                config TEXT NOT NULL DEFAULT '{}',
                description TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (tenant_id, name)
            );
            INSERT INTO orch8_plugins_v79 (name, plugin_type, source, tenant_id, enabled, config, description, created_at, updated_at)
                SELECT name, plugin_type, source, tenant_id, enabled, config, description, created_at, updated_at FROM plugins;
            DROP TABLE plugins;
            ALTER TABLE orch8_plugins_v79 RENAME TO plugins;
        ").execute(&mut *tx).await?;
    }
    tx.commit().await?;
    Ok(())
}
