//! Per-tenant API key management.
//!
//! These endpoints mint, list, and revoke the keys consumed by
//! [`crate::auth::api_key_middleware`]. They are **admin-only**: every handler
//! requires the request to have authenticated with the unscoped root key (the
//! [`AdminContext`](crate::auth::AdminContext) marker). A per-tenant key can
//! never mint or list other keys — that would let a tenant escalate.
//!
//! The plaintext secret is returned **once**, in the create response. It is
//! never stored (only its SHA-256 hash is) and is unrecoverable afterwards.

use axum::Router;
use axum::extract::{Json, Path, Query, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{delete, get, post};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use orch8_types::api_key::ApiCapability;
pub use orch8_types::api_key::ApiKeyMetadata as ApiKeyInfo;
use orch8_types::ids::TenantId;

use crate::AppState;
use crate::auth::OptionalAdmin;
use crate::error::ApiError;

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/api-keys", post(create_api_key).get(list_api_keys))
        .route(
            "/api-keys/{id}",
            get(get_api_key_metadata).delete(revoke_api_key),
        )
        .route("/api-keys/{id}/scoped", delete(revoke_tenant_api_key))
        .route("/api-keys/inventory/page", get(api_key_inventory_page))
}

/// Require that the caller authenticated with the root/admin key.
pub(crate) fn require_admin(admin: &OptionalAdmin) -> Result<(), ApiError> {
    if admin.is_some() {
        Ok(())
    } else {
        // A per-tenant key (or no auth context) may not manage keys.
        Err(ApiError::Forbidden(
            "API key management requires the root API key".into(),
        ))
    }
}

#[derive(Debug, Deserialize, ToSchema)]
pub struct CreateApiKeyRequest {
    /// Tenant the new key authenticates as.
    pub tenant_id: String,
    /// Human-readable label.
    #[serde(default)]
    pub name: String,
    /// Least-privilege roles. Defaults to `operator` when omitted.
    #[serde(default)]
    pub capabilities: Vec<ApiCapability>,
    /// Optional expiry. Omit for a non-expiring key.
    #[serde(default)]
    pub expires_at: Option<chrono::DateTime<chrono::Utc>>,
}

/// Create response — the only place the plaintext `secret` is ever returned.
#[derive(Debug, Serialize, ToSchema)]
pub struct CreatedApiKey {
    pub id: String,
    pub tenant_id: String,
    pub name: String,
    pub capabilities: Vec<ApiCapability>,
    /// One-time plaintext secret. Store it now — it is unrecoverable.
    pub secret: String,
    pub created_at: chrono::DateTime<chrono::Utc>,
    pub expires_at: Option<chrono::DateTime<chrono::Utc>>,
}

#[derive(Debug, Deserialize)]
pub struct ListApiKeysQuery {
    pub tenant_id: String,
}

async fn create_api_key(
    State(state): State<AppState>,
    admin: OptionalAdmin,
    Json(body): Json<CreateApiKeyRequest>,
) -> Result<impl IntoResponse, ApiError> {
    require_admin(&admin)?;
    if body.tenant_id.trim().is_empty() {
        return Err(ApiError::InvalidArgument("tenant_id is required".into()));
    }

    if body.capabilities.contains(&ApiCapability::BrowserWorker) {
        return Err(ApiError::InvalidArgument(
            "browser_worker is reserved for short-lived browser sessions \
             (POST /runtimes/browser-sessions)"
                .into(),
        ));
    }
    if body.capabilities.contains(&ApiCapability::DeviceNode) {
        return Err(ApiError::InvalidArgument(
            "device_node is reserved for short-lived device sessions \
             (POST /runtimes/device-sessions)"
                .into(),
        ));
    }
    if let Some(expires_at) = body.expires_at {
        let now = chrono::Utc::now();
        if expires_at <= now {
            return Err(ApiError::InvalidArgument(
                "expires_at must be in the future".into(),
            ));
        }
    }
    let existing = state
        .storage
        .list_api_keys(&TenantId::unchecked(&body.tenant_id))
        .await
        .map_err(|e| ApiError::from_storage(e, "api_key"))?;
    if existing.len() >= 100 {
        return Err(ApiError::InvalidArgument(
            "tenant has reached the maximum of 100 API keys".into(),
        ));
    }
    let capabilities = if body.capabilities.is_empty() {
        vec![ApiCapability::Operator]
    } else {
        body.capabilities
    };
    let minted = orch8_types::api_key::mint_scoped(
        body.tenant_id.clone(),
        body.name.clone(),
        body.expires_at,
        capabilities,
    );
    state
        .storage
        .create_api_key(&minted.record)
        .await
        .map_err(|e| ApiError::from_storage(e, "api_key"))?;

    Ok((
        StatusCode::CREATED,
        Json(CreatedApiKey {
            id: minted.record.id,
            tenant_id: minted.record.tenant_id,
            name: minted.record.name,
            capabilities: minted.record.capabilities,
            secret: minted.secret,
            created_at: minted.record.created_at,
            expires_at: minted.record.expires_at,
        }),
    ))
}

async fn list_api_keys(
    State(state): State<AppState>,
    admin: OptionalAdmin,
    Query(q): Query<ListApiKeysQuery>,
) -> Result<impl IntoResponse, ApiError> {
    require_admin(&admin)?;
    if q.tenant_id.trim().is_empty() {
        return Err(ApiError::InvalidArgument(
            "tenant_id query parameter is required".into(),
        ));
    }
    let keys = state
        .storage
        .list_api_keys(&TenantId::unchecked(q.tenant_id))
        .await
        .map_err(|e| ApiError::from_storage(e, "api_key"))?;
    let infos: Vec<ApiKeyInfo> = keys.into_iter().map(ApiKeyInfo::from).collect();
    Ok(Json(infos))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ExactApiKeyQuery {
    tenant_id: String,
}

fn exact_tenant(tenant_id: String) -> Result<TenantId, ApiError> {
    if tenant_id.trim().is_empty() || tenant_id.contains('\0') {
        return Err(ApiError::InvalidArgument(
            "tenant_id query parameter is required".into(),
        ));
    }
    Ok(TenantId::unchecked(tenant_id))
}

const API_KEY_PAGE_SIZE: u32 = 250;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ApiKeyInventoryQuery {
    tenant_id: String,
    after: Option<String>,
}

#[derive(Serialize, ToSchema)]
pub struct ApiKeyInventoryPage {
    tenant_id: String,
    /// Exclusive public ID cursor used by the requested page.
    #[schema(required = true)]
    after: Option<String>,
    items: Vec<ApiKeyInfo>,
    /// Last public ID when another page is available.
    #[schema(required = true)]
    next_after: Option<String>,
}

#[utoipa::path(
    get, path = "/api-keys/inventory/page", tag = "api_keys",
    params(("tenant_id" = String, Query, description = "Key owner tenant"),
           ("after" = Option<String>, Query, description = "Exclusive public ID from the previous page")),
    responses((status = 200, description = "Up to 250 redacted keys ordered by public ID", body = ApiKeyInventoryPage),
              (status = 400, description = "Invalid query or cursor"),
              (status = 403, description = "Root authorization required"))
)]
pub(crate) async fn api_key_inventory_page(
    State(state): State<AppState>,
    admin: OptionalAdmin,
    Query(query): Query<ApiKeyInventoryQuery>,
) -> Result<impl IntoResponse, ApiError> {
    require_admin(&admin)?;
    let tenant = exact_tenant(query.tenant_id)?;
    if query
        .after
        .as_ref()
        .is_some_and(|cursor| cursor.len() > 4096 || cursor.contains('\0'))
    {
        return Err(ApiError::InvalidArgument(
            "invalid API key inventory cursor".into(),
        ));
    }
    let mut items = state
        .storage
        .api_key_inventory_page(&tenant, query.after.as_deref(), API_KEY_PAGE_SIZE + 1)
        .await
        .map_err(|error| ApiError::from_storage(error, "api_key"))?;
    let has_more = items.len() > API_KEY_PAGE_SIZE as usize;
    items.truncate(API_KEY_PAGE_SIZE as usize);
    let next_after = items
        .last()
        .filter(|_| has_more)
        .map(|item| item.id.clone());
    Ok((
        [(axum::http::header::CACHE_CONTROL, "no-store")],
        Json(ApiKeyInventoryPage {
            tenant_id: tenant.as_str().to_owned(),
            after: query.after,
            items,
            next_after,
        }),
    ))
}

#[derive(Serialize, ToSchema)]
pub struct ApiKeyLookup {
    tenant_id: String,
    id: String,
    #[schema(required = true)]
    key: Option<orch8_types::api_key::ApiKeyMetadata>,
}

#[utoipa::path(
    get, path = "/api-keys/{id}", tag = "api_keys",
    params(("id" = String, Path, description = "Public key ID"),
           ("tenant_id" = String, Query, description = "Key owner tenant")),
    responses((status = 200, description = "Exact metadata or null for a tenant-scoped miss", body = ApiKeyLookup),
              (status = 403, description = "Root authorization required"))
)]
pub(crate) async fn get_api_key_metadata(
    State(state): State<AppState>,
    admin: OptionalAdmin,
    Path(id): Path<String>,
    Query(query): Query<ExactApiKeyQuery>,
) -> Result<impl IntoResponse, ApiError> {
    require_admin(&admin)?;
    let tenant = exact_tenant(query.tenant_id)?;
    let key = state
        .storage
        .get_api_key_metadata(&tenant, &id)
        .await
        .map_err(|error| ApiError::from_storage(error, "api_key"))?;
    Ok((
        [(axum::http::header::CACHE_CONTROL, "no-store")],
        Json(ApiKeyLookup {
            tenant_id: tenant.as_str().to_owned(),
            id,
            key,
        }),
    ))
}

#[utoipa::path(
    delete, path = "/api-keys/{id}/scoped", tag = "api_keys",
    params(("id" = String, Path, description = "Public key ID"),
           ("tenant_id" = String, Query, description = "Key owner tenant")),
    responses((status = 204, description = "Tenant key revoked"),
              (status = 403, description = "Root authorization required"),
              (status = 404, description = "No key with this ID in the tenant"))
)]
pub(crate) async fn revoke_tenant_api_key(
    State(state): State<AppState>,
    admin: OptionalAdmin,
    Path(id): Path<String>,
    Query(query): Query<ExactApiKeyQuery>,
) -> Result<StatusCode, ApiError> {
    require_admin(&admin)?;
    let tenant = exact_tenant(query.tenant_id)?;
    let revoked = state
        .storage
        .revoke_tenant_api_key(&tenant, &id)
        .await
        .map_err(|error| ApiError::from_storage(error, "api_key"))?;
    if revoked {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(ApiError::NotFound("api_key".into()))
    }
}

async fn revoke_api_key(
    State(state): State<AppState>,
    admin: OptionalAdmin,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, ApiError> {
    require_admin(&admin)?;
    let revoked = state
        .storage
        .revoke_api_key(&id)
        .await
        .map_err(|e| ApiError::from_storage(e, "api_key"))?;
    if revoked {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(ApiError::NotFound("api_key".into()))
    }
}

#[cfg(test)]
#[path = "api_keys_contract_tests.rs"]
mod contract_tests;
