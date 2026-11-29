use chrono::{DateTime, Utc};
use orch8_types::api_key::{ApiKeyMetadata, ApiKeyRecord};
use orch8_types::error::StorageError;
use orch8_types::ids::TenantId;

use super::PostgresStorage;

pub(super) async fn create(
    store: &PostgresStorage,
    key: &ApiKeyRecord,
) -> Result<(), StorageError> {
    if key.capabilities.is_empty() {
        return Err(StorageError::Constraint(
            "api key must carry at least one capability".into(),
        ));
    }
    sqlx::query(
        r"INSERT INTO api_keys (id, tenant_id, name, capabilities_json, key_hash, created_at, last_used_at, expires_at, revoked)
          VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)",
    )
    .bind(&key.id)
    .bind(&key.tenant_id)
    .bind(&key.name)
    .bind(serde_json::to_string(&key.capabilities)?)
    .bind(&key.key_hash)
    .bind(key.created_at)
    .bind(key.last_used_at)
    .bind(key.expires_at)
    .bind(key.revoked)
    .execute(&store.pool)
    .await?;
    Ok(())
}

pub(super) async fn lookup_by_hash(
    store: &PostgresStorage,
    key_hash: &str,
) -> Result<Option<ApiKeyRecord>, StorageError> {
    let row = sqlx::query_as::<_, ApiKeyRow>(
        r"SELECT id, tenant_id, name, capabilities_json, key_hash, created_at, last_used_at, expires_at, revoked
          FROM api_keys WHERE key_hash = $1",
    )
    .bind(key_hash)
    .fetch_optional(&store.pool)
    .await?;
    row.map(ApiKeyRow::into_record).transpose()
}

pub(super) async fn list(
    store: &PostgresStorage,
    tenant_id: &TenantId,
) -> Result<Vec<ApiKeyRecord>, StorageError> {
    let rows = sqlx::query_as::<_, ApiKeyRow>(
        r"SELECT id, tenant_id, name, capabilities_json, key_hash, created_at, last_used_at, expires_at, revoked
          FROM api_keys WHERE tenant_id = $1 ORDER BY created_at DESC LIMIT 1000",
    )
    .bind(tenant_id.as_str())
    .fetch_all(&store.pool)
    .await?;
    rows.into_iter().map(ApiKeyRow::into_record).collect()
}

pub(super) async fn touch(
    store: &PostgresStorage,
    id: &str,
    at: DateTime<Utc>,
) -> Result<(), StorageError> {
    sqlx::query("UPDATE api_keys SET last_used_at = $1 WHERE id = $2")
        .bind(at)
        .bind(id)
        .execute(&store.pool)
        .await?;
    Ok(())
}

pub(super) async fn metadata(
    store: &PostgresStorage,
    tenant_id: &TenantId,
    id: &str,
) -> Result<Option<ApiKeyMetadata>, StorageError> {
    let row: Option<ApiKeyMetadataRow> = sqlx::query_as(
        "SELECT id, tenant_id, name, capabilities_json, created_at, last_used_at, expires_at, revoked
         FROM api_keys WHERE id = $1 AND tenant_id = $2",
    )
    .bind(id)
    .bind(tenant_id.as_str())
    .fetch_optional(&store.pool)
    .await?;
    row.map(ApiKeyMetadataRow::into_metadata).transpose()
}

pub(super) async fn inventory_page(
    store: &PostgresStorage,
    tenant_id: &TenantId,
    after: Option<&str>,
    limit: u32,
) -> Result<Vec<ApiKeyMetadata>, StorageError> {
    let rows: Vec<ApiKeyMetadataRow> = sqlx::query_as(
        r#"SELECT id, tenant_id, name, capabilities_json, created_at, last_used_at, expires_at, revoked
           FROM api_keys WHERE tenant_id = $1 AND id COLLATE "C" >= COALESCE($2::text, '')
            AND ($2::text IS NULL OR id COLLATE "C" <> $2)
          ORDER BY id COLLATE "C" LIMIT $3"#,
    )
    .bind(tenant_id.as_str())
    .bind(after)
    .bind(i64::from(limit))
    .fetch_all(&store.pool)
    .await?;
    rows.into_iter()
        .map(ApiKeyMetadataRow::into_metadata)
        .collect()
}

pub(super) async fn revoke(store: &PostgresStorage, id: &str) -> Result<bool, StorageError> {
    revoke_matching(store, id, None).await
}

pub(super) async fn revoke_tenant(
    store: &PostgresStorage,
    tenant_id: &TenantId,
    id: &str,
) -> Result<bool, StorageError> {
    revoke_matching(store, id, Some(tenant_id)).await
}

async fn revoke_matching(
    store: &PostgresStorage,
    id: &str,
    tenant_id: Option<&TenantId>,
) -> Result<bool, StorageError> {
    // Invalidate this node's cached authorization using the hash from the updated row.
    let key_hash: Option<String> = sqlx::query_scalar(
        "UPDATE api_keys SET revoked = TRUE WHERE id = $1
         AND ($2::text IS NULL OR tenant_id = $2) RETURNING key_hash",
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

#[derive(sqlx::FromRow)]
struct ApiKeyRow {
    #[sqlx(flatten)]
    metadata: ApiKeyMetadataRow,
    key_hash: String,
}

impl ApiKeyRow {
    fn into_record(self) -> Result<ApiKeyRecord, StorageError> {
        let metadata = self.metadata.into_metadata()?;
        Ok(ApiKeyRecord {
            id: metadata.id,
            tenant_id: metadata.tenant_id,
            name: metadata.name,
            capabilities: metadata.capabilities,
            key_hash: self.key_hash,
            created_at: metadata.created_at,
            last_used_at: metadata.last_used_at,
            expires_at: metadata.expires_at,
            revoked: metadata.revoked,
        })
    }
}

#[derive(sqlx::FromRow)]
struct ApiKeyMetadataRow {
    id: String,
    tenant_id: String,
    name: String,
    capabilities_json: String,
    created_at: DateTime<Utc>,
    last_used_at: Option<DateTime<Utc>>,
    expires_at: Option<DateTime<Utc>>,
    revoked: bool,
}

impl ApiKeyMetadataRow {
    fn into_metadata(self) -> Result<ApiKeyMetadata, StorageError> {
        Ok(ApiKeyMetadata {
            id: self.id,
            tenant_id: self.tenant_id,
            name: self.name,
            // An empty stored list grants no capabilities.
            capabilities: serde_json::from_str(&self.capabilities_json)?,
            created_at: self.created_at,
            last_used_at: self.last_used_at,
            expires_at: self.expires_at,
            revoked: self.revoked,
        })
    }
}
