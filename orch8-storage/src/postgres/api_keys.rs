use orch8_types::error::StorageError;
use orch8_types::ids::TenantId;

use super::PostgresStorage;

pub(super) async fn revoke_matching(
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
