use orch8_types::error::StorageError;
use orch8_types::ids::TenantId;

use super::SqliteStorage;

pub(super) async fn revoke_matching(
    store: &SqliteStorage,
    id: &str,
    tenant_id: Option<&TenantId>,
) -> Result<bool, StorageError> {
    // Invalidate this node's cached authorization using the hash from the updated row.
    let key_hash: Option<String> = sqlx::query_scalar(
        "UPDATE api_keys SET revoked = 1 WHERE id = ?1
         AND (?2 IS NULL OR tenant_id = ?2) RETURNING key_hash",
    )
    .bind(id)
    .bind(tenant_id.map(TenantId::as_str))
    .fetch_optional(&store.pool)
    .await?;
    if let Some(ref hash) = key_hash {
        crate::api_key_cache::invalidate(hash).await;
    }
    Ok(key_hash.is_some())
}

#[cfg(test)]
mod tests {
    use orch8_types::api_key::{ApiCapability, mint_scoped};
    use orch8_types::error::StorageError;

    use super::SqliteStorage;
    use crate::AdminStore as _;

    async fn insert_raw_row(store: &SqliteStorage, key_hash: &str, capabilities_json: &str) {
        sqlx::query(
            "INSERT INTO api_keys (id, tenant_id, name, capabilities_json, key_hash, created_at)
             VALUES (?1, 'acme', 'raw', ?2, ?3, '2026-01-01T00:00:00+00:00')",
        )
        .bind(format!("ak_{key_hash}"))
        .bind(capabilities_json)
        .bind(key_hash)
        .execute(store.pool())
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn stored_empty_capability_list_reads_back_as_no_capabilities() {
        let store = SqliteStorage::in_memory().await.unwrap();
        let hash = uuid::Uuid::new_v4().simple().to_string();
        insert_raw_row(&store, &hash, "[]").await;

        let record = store.lookup_api_key_by_hash(&hash).await.unwrap().unwrap();

        assert_eq!(record.capabilities, Vec::<ApiCapability>::new());
    }

    #[tokio::test]
    async fn create_api_key_rejects_an_empty_capability_grant() {
        let store = SqliteStorage::in_memory().await.unwrap();
        let minted = mint_scoped("acme", "empty", None, vec![]);

        let err = store.create_api_key(&minted.record).await.unwrap_err();

        assert!(matches!(err, StorageError::Constraint(_)), "{err:?}");
    }

    #[tokio::test]
    async fn legacy_key_without_capabilities_column_gains_all_capabilities_on_upgrade() {
        let path = std::env::temp_dir().join(format!(
            "orch8-legacy-api-keys-{}.db",
            uuid::Uuid::new_v4().simple()
        ));
        {
            let opts = sqlx::sqlite::SqliteConnectOptions::new()
                .filename(&path)
                .create_if_missing(true);
            let pool = sqlx::SqlitePool::connect_with(opts).await.unwrap();
            sqlx::query(
                "CREATE TABLE api_keys (
                    id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL, name TEXT NOT NULL DEFAULT '',
                    key_hash TEXT NOT NULL UNIQUE, created_at TEXT NOT NULL, last_used_at TEXT,
                    expires_at TEXT, revoked INTEGER NOT NULL DEFAULT 0)",
            )
            .execute(&pool)
            .await
            .unwrap();
            sqlx::query(
                "INSERT INTO api_keys (id, tenant_id, key_hash, created_at)
                 VALUES ('ak_legacy', 'acme', 'legacy-hash', '2026-01-01T00:00:00+00:00')",
            )
            .execute(&pool)
            .await
            .unwrap();
            pool.close().await;
        }

        let store = SqliteStorage::file(path.to_str().unwrap()).await.unwrap();
        let record = store
            .lookup_api_key_by_hash("legacy-hash")
            .await
            .unwrap()
            .unwrap();
        drop(store);
        let _ = std::fs::remove_file(&path);

        assert_eq!(record.capabilities, ApiCapability::all());
    }
}
