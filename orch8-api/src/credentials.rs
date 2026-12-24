//! Credentials registry: CRUD management for shared secrets.
//!
//! Secrets are referenced from step params via `credentials://<id>`.
//! Responses use [`CredentialResponse`] which completely strips secret
//! material (`value`, `refresh_token`) — credential values never leave the
//! server. They are only resolved internally by step handlers (LLM, HTTP,
//! etc.) via the `credentials://` scheme.

use axum::Router;
use axum::extract::{Json, Path, Query, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::get;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use orch8_types::config::SecretString;
use orch8_types::credential::{CredentialDef, CredentialInventoryEntry, CredentialKind};
use orch8_types::ids::TenantId;

use crate::AppState;
use crate::error::ApiError;
use crate::security::validate_public_url;

pub fn routes() -> Router<AppState> {
    Router::new()
        .route(
            "/credentials",
            get(list_credentials).post(create_credential),
        )
        .route(
            "/credentials/inventory/page",
            get(credential_inventory_page),
        )
        .route(
            "/credentials/{id}",
            get(get_credential)
                .delete(delete_credential)
                .patch(update_credential),
        )
}

#[derive(Serialize, Deserialize, ToSchema)]
pub struct CreateCredentialRequest {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub kind: CredentialKind,
    /// Raw secret value (typically JSON) — will be stored and redacted on read.
    pub value: String,
    #[serde(default)]
    pub tenant_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refresh_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refresh_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

#[derive(Serialize, Deserialize, ToSchema)]
pub struct UpdateCredentialRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<CredentialKind>,
    /// When set, replaces the stored secret. Write-only — never returned.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refresh_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refresh_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

/// API response for credentials — secret material is completely stripped.
///
/// Credential values never leave the server; they are only resolved
/// internally by step handlers (LLM, HTTP, etc.) via `credentials://<id>`.
#[derive(Debug, Serialize, ToSchema)]
pub struct CredentialResponse {
    pub id: String,
    #[serde(default)]
    pub tenant_id: String,
    pub name: String,
    #[serde(default)]
    pub kind: CredentialKind,
    /// Whether this credential can be resolved by step handlers.
    pub enabled: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub refresh_url: Option<String>,
    /// Whether a refresh token is configured (true/false, never the value).
    pub has_refresh_token: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub created_at: chrono::DateTime<chrono::Utc>,
    pub updated_at: chrono::DateTime<chrono::Utc>,
}

impl From<CredentialDef> for CredentialResponse {
    fn from(c: CredentialDef) -> Self {
        Self {
            id: c.id,
            tenant_id: c.tenant_id,
            name: c.name,
            kind: c.kind,
            enabled: c.enabled,
            expires_at: c.expires_at,
            refresh_url: c.refresh_url,
            has_refresh_token: c.refresh_token.is_some(),
            description: c.description,
            created_at: c.created_at,
            updated_at: c.updated_at,
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct CredentialQuery {
    #[serde(default)]
    pub tenant_id: Option<String>,
    #[serde(default = "default_limit")]
    pub limit: u32,
}

fn default_limit() -> u32 {
    100
}

const MAX_CREDENTIAL_VALUE_BYTES: usize = 256 * 1024;

fn validate_credential_payload(
    kind: &CredentialKind,
    value_len: usize,
    refresh_url: Option<&str>,
    refresh_token_len: Option<usize>,
) -> Result<(), ApiError> {
    if value_len > MAX_CREDENTIAL_VALUE_BYTES {
        return Err(ApiError::PayloadTooLarge(
            "credential value exceeds 256 KiB".into(),
        ));
    }
    if refresh_token_len.is_some_and(|len| len > MAX_CREDENTIAL_VALUE_BYTES) {
        return Err(ApiError::PayloadTooLarge(
            "credential refresh_token exceeds 256 KiB".into(),
        ));
    }
    if matches!(kind, CredentialKind::Oauth2)
        && refresh_url.is_some()
        && refresh_token_len.is_none()
    {
        return Err(ApiError::InvalidArgument(
            "oauth2 credential with refresh_url requires refresh_token".into(),
        ));
    }
    Ok(())
}

async fn create_credential(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Json(body): Json<CreateCredentialRequest>,
) -> Result<impl IntoResponse, ApiError> {
    if body.id.is_empty() || body.name.is_empty() || body.value.is_empty() {
        return Err(ApiError::InvalidArgument(
            "id, name, and value are required".into(),
        ));
    }
    if body.id.len() > 255 {
        return Err(ApiError::InvalidArgument(
            "id must not exceed 255 characters".into(),
        ));
    }
    // Ids flow straight into the `credentials://<id>` URI scheme; keep them
    // URL-safe so parsing never needs percent-decoding.
    if !body
        .id
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.')
    {
        return Err(ApiError::InvalidArgument(
            "id may only contain alphanumerics, '-', '_', '.'".into(),
        ));
    }
    validate_credential_payload(
        &body.kind,
        body.value.len(),
        body.refresh_url.as_deref(),
        body.refresh_token.as_ref().map(String::len),
    )?;
    if let Some(ref url) = body.refresh_url {
        validate_public_url(url).map_err(|e| ApiError::InvalidArgument(e.to_string()))?;
    }

    let tenant_id = crate::auth::enforce_tenant_create(
        &tenant_ctx,
        &TenantId::unchecked(body.tenant_id.clone()),
    )?;

    let now = chrono::Utc::now();
    let credential = CredentialDef {
        id: body.id,
        tenant_id: tenant_id.into_string(),
        name: body.name,
        kind: body.kind,
        value: SecretString::new(body.value),
        expires_at: body.expires_at,
        refresh_url: body.refresh_url,
        refresh_token: body.refresh_token.map(SecretString::new),
        enabled: true,
        description: body.description,
        created_at: now,
        updated_at: now,
    };

    state
        .storage
        .create_credential(&credential)
        .await
        .map_err(|e| ApiError::from_storage(e, "credential"))?;

    Ok((
        StatusCode::CREATED,
        Json(CredentialResponse::from(credential)),
    ))
}

async fn list_credentials(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Query(query): Query<CredentialQuery>,
) -> Result<impl IntoResponse, ApiError> {
    let tenant_ref = crate::auth::scoped_tenant_id(&tenant_ctx, query.tenant_id.as_deref());
    let limit = query.limit.min(1000);
    let credentials = state
        .storage
        .list_credentials(tenant_ref.as_ref(), limit)
        .await
        .map_err(|e| ApiError::from_storage(e, "credential"))?;
    let response: Vec<CredentialResponse> = credentials.into_iter().map(Into::into).collect();
    Ok(Json(response))
}

const INVENTORY_PAGE_SIZE: u32 = 250;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CredentialInventoryQuery {
    tenant_id: Option<String>,
    after: Option<String>,
}

#[derive(Serialize, ToSchema)]
pub struct CredentialInventoryPage {
    /// Effective tenant scope. Null represents all credentials visible to the caller.
    #[schema(required = true)]
    tenant_id: Option<String>,
    /// Exclusive ID cursor used for this page.
    #[schema(required = true)]
    after: Option<String>,
    items: Vec<CredentialInventoryEntry>,
    /// ID to send as the next cursor. Null marks the end of the inventory.
    #[schema(required = true)]
    next_after: Option<String>,
}

/// List up to 250 visible credentials in bytewise ID order.
#[utoipa::path(
    get, path = "/credentials/inventory/page", tag = "credentials",
    params(
        ("tenant_id" = Option<String>, Query, description = "Requested tenant scope"),
        ("after" = Option<String>, Query, description = "Exclusive credential ID from the previous page")
    ),
    responses(
        (status = 200, description = "Credential metadata page", body = CredentialInventoryPage),
        (status = 400, description = "Invalid query or cursor")
    )
)]
pub(crate) async fn credential_inventory_page(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Query(query): Query<CredentialInventoryQuery>,
) -> Result<impl IntoResponse, ApiError> {
    if query
        .after
        .as_ref()
        .is_some_and(|cursor| cursor.len() > 4096 || cursor.contains('\0'))
    {
        return Err(ApiError::InvalidArgument(
            "invalid credential inventory cursor".into(),
        ));
    }
    let tenant = crate::auth::scoped_tenant_id(&tenant_ctx, query.tenant_id.as_deref());
    let mut items = state
        .storage
        .credential_inventory_page(
            tenant.as_ref(),
            query.after.as_deref(),
            INVENTORY_PAGE_SIZE + 1,
        )
        .await
        .map_err(|error| ApiError::from_storage(error, "credential inventory"))?;
    let has_more = items.len() > INVENTORY_PAGE_SIZE as usize;
    items.truncate(INVENTORY_PAGE_SIZE as usize);
    let next_after = items
        .last()
        .filter(|_| has_more)
        .map(|item| item.id.clone());
    Ok((
        [(axum::http::header::CACHE_CONTROL, "no-store")],
        Json(CredentialInventoryPage {
            tenant_id: tenant.map(|tenant| tenant.as_str().to_owned()),
            after: query.after,
            items,
            next_after,
        }),
    ))
}

async fn get_credential(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, ApiError> {
    let credential = state
        .storage
        .get_credential(
            tenant_ctx.as_ref().map(|axum::Extension(c)| &c.tenant_id),
            &id,
        )
        .await
        .map_err(|e| ApiError::from_storage(e, "credential"))?
        .ok_or_else(|| ApiError::NotFound(format!("credential '{id}'")))?;
    crate::auth::enforce_tenant_access(
        &tenant_ctx,
        &TenantId::unchecked(credential.tenant_id.clone()),
        &format!("credential '{id}'"),
    )?;
    Ok(Json(CredentialResponse::from(credential)))
}

async fn update_credential(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<String>,
    Json(body): Json<UpdateCredentialRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let mut credential = state
        .storage
        .get_credential(
            tenant_ctx.as_ref().map(|axum::Extension(c)| &c.tenant_id),
            &id,
        )
        .await
        .map_err(|e| ApiError::from_storage(e, "credential"))?
        .ok_or_else(|| ApiError::NotFound(format!("credential '{id}'")))?;
    crate::auth::enforce_tenant_access(
        &tenant_ctx,
        &TenantId::unchecked(credential.tenant_id.clone()),
        &format!("credential '{id}'"),
    )?;

    if let Some(name) = body.name {
        credential.name = name;
    }
    if let Some(kind) = body.kind {
        credential.kind = kind;
    }
    if let Some(value) = body.value {
        credential.value = SecretString::new(value);
    }
    if let Some(expires_at) = body.expires_at {
        credential.expires_at = Some(expires_at);
    }
    if let Some(refresh_url) = body.refresh_url {
        // M-3: `create_credential` validates `refresh_url` against the SSRF
        // guard (no internal/link-local/loopback targets) but the update path
        // did not, letting an update silently point a credential's refresh at
        // an internal address that create would have rejected outright.
        validate_public_url(&refresh_url).map_err(|e| ApiError::InvalidArgument(e.to_string()))?;
        credential.refresh_url = Some(refresh_url);
    }
    if let Some(refresh_token) = body.refresh_token {
        credential.refresh_token = Some(SecretString::new(refresh_token));
    }
    if let Some(enabled) = body.enabled {
        credential.enabled = enabled;
    }
    if let Some(description) = body.description {
        credential.description = Some(description);
    }
    // Apply the same limits and cross-field validation as creation. Without
    // this final-state check, PATCH could store a multi-megabyte secret or
    // change an existing credential into an unusable OAuth2 configuration.
    validate_credential_payload(
        &credential.kind,
        credential.value.expose().len(),
        credential.refresh_url.as_deref(),
        credential
            .refresh_token
            .as_ref()
            .map(|token| token.expose().len()),
    )?;
    // CAS on the `updated_at` we read: the OAuth2 refresh loop rotates
    // `value`/`refresh_token` in the background, and a blind full-row write
    // of this (possibly stale) snapshot would put a revoked refresh token
    // back and kill the credential. A lost race is a 409 — the client
    // re-reads and retries.
    let expected_updated_at = credential.updated_at;
    let written = state
        .storage
        .update_credential_cas(&credential, expected_updated_at)
        .await
        .map_err(|e| ApiError::from_storage(e, "credential"))?;
    if !written {
        return Err(ApiError::Conflict(format!(
            "credential '{id}' was modified concurrently (e.g. by an OAuth2 token refresh); re-read and retry"
        )));
    }
    credential.updated_at = chrono::Utc::now();

    Ok(Json(CredentialResponse::from(credential)))
}

async fn delete_credential(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, ApiError> {
    let credential = state
        .storage
        .get_credential(
            tenant_ctx.as_ref().map(|axum::Extension(c)| &c.tenant_id),
            &id,
        )
        .await
        .map_err(|e| ApiError::from_storage(e, "credential"))?
        .ok_or_else(|| ApiError::NotFound(format!("credential '{id}'")))?;
    crate::auth::enforce_tenant_access(
        &tenant_ctx,
        &TenantId::unchecked(credential.tenant_id.clone()),
        &format!("credential '{id}'"),
    )?;

    state
        .storage
        .delete_credential(&id)
        .await
        .map_err(|e| ApiError::from_storage(e, "credential"))?;

    Ok(StatusCode::NO_CONTENT)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use orch8_types::config::SecretString;
    use orch8_types::credential::{CredentialDef, CredentialKind};

    fn mk_credential() -> CredentialDef {
        CredentialDef {
            id: "cred_1".into(),
            tenant_id: "tenant_a".into(),
            name: "API Key".into(),
            kind: CredentialKind::ApiKey,
            value: SecretString::new("secret123".into()),
            expires_at: None,
            refresh_url: None,
            refresh_token: Some(SecretString::new("refresh456".into())),
            enabled: true,
            description: Some("test cred".into()),
            created_at: Utc::now(),
            updated_at: Utc::now(),
        }
    }

    #[test]
    fn credential_response_strips_secret_value() {
        let cred = mk_credential();
        let resp: CredentialResponse = cred.into();
        // Secret value must never appear in the response.
        // The struct has no `value` field, so compilation is the main guard.
        assert_eq!(resp.id, "cred_1");
        assert_eq!(resp.name, "API Key");
        assert_eq!(resp.tenant_id, "tenant_a");
    }

    #[test]
    fn credential_response_has_refresh_token_flag() {
        let mut cred = mk_credential();
        let resp: CredentialResponse = cred.clone().into();
        assert!(resp.has_refresh_token);

        cred.refresh_token = None;
        let resp2: CredentialResponse = cred.into();
        assert!(!resp2.has_refresh_token);
    }

    #[test]
    fn credential_response_preserves_optional_fields() {
        let mut cred = mk_credential();
        cred.expires_at = Some(Utc::now());
        cred.refresh_url = Some("https://example.com/refresh".into());
        let resp: CredentialResponse = cred.into();
        assert!(resp.expires_at.is_some());
        assert_eq!(
            resp.refresh_url.as_deref(),
            Some("https://example.com/refresh")
        );
    }

    #[test]
    fn credential_response_reflects_enabled() {
        let mut cred = mk_credential();
        cred.enabled = false;
        let resp: CredentialResponse = cred.into();
        assert!(!resp.enabled);
    }

    #[test]
    fn credential_payload_limits_value_and_refresh_token() {
        assert!(matches!(
            validate_credential_payload(
                &CredentialKind::ApiKey,
                MAX_CREDENTIAL_VALUE_BYTES + 1,
                None,
                None,
            ),
            Err(ApiError::PayloadTooLarge(_))
        ));
        assert!(matches!(
            validate_credential_payload(
                &CredentialKind::Oauth2,
                1,
                Some("https://example.com/token"),
                Some(MAX_CREDENTIAL_VALUE_BYTES + 1),
            ),
            Err(ApiError::PayloadTooLarge(_))
        ));
    }

    #[test]
    fn oauth_payload_requires_refresh_token_when_refresh_url_is_set() {
        assert!(matches!(
            validate_credential_payload(
                &CredentialKind::Oauth2,
                1,
                Some("https://example.com/token"),
                None,
            ),
            Err(ApiError::InvalidArgument(_))
        ));
        assert!(
            validate_credential_payload(
                &CredentialKind::Oauth2,
                1,
                Some("https://example.com/token"),
                Some(1),
            )
            .is_ok()
        );
    }
}
