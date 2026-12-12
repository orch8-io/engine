//! Artifact read endpoints.
//!
//! Exposes the durable-artifact primitive over HTTP so a control plane / viewer
//! can list an instance's artifacts and fetch their bytes. Both are tenant-
//! scoped: the instance the artifact belongs to must be owned by the caller
//! (when a tenant header is present), mirroring `get_instance`.

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use uuid::Uuid;

use orch8_types::ids::InstanceId;

use crate::AppState;
use crate::auth::TenantContext;
use crate::error::ApiError;

/// Verify the instance exists and (when a tenant header is present) is owned by
/// the caller. Returns the same opaque `NotFound` for both "missing" and
/// "cross-tenant" so an artifact's existence can't be probed across tenants.
async fn require_owned_instance(
    state: &AppState,
    tenant: Option<&TenantContext>,
    instance_id: InstanceId,
    not_found: impl Fn() -> ApiError,
) -> Result<(), ApiError> {
    let inst = state
        .storage
        .get_instance(instance_id)
        .await
        .map_err(|e| ApiError::from_storage(e, "instance"))?
        .ok_or_else(&not_found)?;
    if let Some(ctx) = tenant
        && inst.tenant_id != ctx.tenant_id
    {
        return Err(not_found());
    }
    Ok(())
}

#[utoipa::path(
    get, path = "/instances/{id}/artifacts", tag = "instances",
    params(("id" = Uuid, Path, description = "Instance ID")),
    responses(
        (status = 200, description = "Artifact metadata for the instance", body = serde_json::Value),
        (status = 404, description = "Instance not found"),
    )
)]
pub async fn list_instance_artifacts(
    State(state): State<AppState>,
    tenant_ctx: Option<axum::Extension<TenantContext>>,
    Path(id): Path<Uuid>,
) -> Result<impl IntoResponse, ApiError> {
    let instance_id = InstanceId::from_uuid(id);
    require_owned_instance(
        &state,
        tenant_ctx.as_ref().map(|e| &e.0),
        instance_id,
        || ApiError::NotFound(format!("instance {id}")),
    )
    .await?;

    let metas = async { state.storage.resources()?.list_artifacts(instance_id).await }
        .await
        .map_err(|e| ApiError::from_storage(e, "artifacts"))?;

    let items: Vec<_> = metas
        .into_iter()
        .map(|m| serde_json::json!({ "key": m.key, "size": m.size, "uri": format!("artifact://{}", m.key) }))
        .collect();
    Ok(Json(serde_json::json!({ "items": items })))
}

/// Optional query params for [`get_artifact_bytes`].
#[derive(Debug, Deserialize)]
pub struct ArtifactBytesQuery {
    /// Override the response `Content-Type` (the value isn't stored alongside
    /// the bytes; callers that know the type — e.g. from the producing step's
    /// `ArtifactRef` — can pass it for an accurate download type). The bytes
    /// are always served with `Content-Disposition: attachment` and
    /// `X-Content-Type-Options: nosniff`, never rendered inline.
    pub content_type: Option<String>,
}

#[utoipa::path(
    get, path = "/artifacts/{key}", tag = "instances",
    params(
        ("key" = String, Path, description = "Artifact object key (`<instance_id>/<artifact_id>`); the route is the wildcard `/artifacts/{*key}`, so the key keeps its slashes"),
        ("content_type" = Option<String>, Query, description = "Override response Content-Type"),
    ),
    responses(
        (status = 200, description = "Raw artifact bytes"),
        (status = 404, description = "Artifact not found"),
    )
)]
pub async fn get_artifact_bytes(
    State(state): State<AppState>,
    tenant_ctx: Option<axum::Extension<TenantContext>>,
    Path(key): Path<String>,
    Query(q): Query<ArtifactBytesQuery>,
) -> Result<Response, ApiError> {
    let not_found = || ApiError::NotFound(format!("artifact {key}"));

    // The key is `<instance_id>/<artifact_id>` — tenant-scope by the owning
    // instance parsed from the prefix.
    let instance_id = key
        .split('/')
        .next()
        .and_then(|s| Uuid::parse_str(s).ok())
        .map(InstanceId::from_uuid)
        .ok_or_else(not_found)?;
    require_owned_instance(
        &state,
        tenant_ctx.as_ref().map(|e| &e.0),
        instance_id,
        not_found,
    )
    .await?;

    let bytes = async { state.storage.resources()?.get_artifact(&key).await }
        .await
        .map_err(|e| ApiError::from_storage(e, "artifact"))?
        .ok_or_else(not_found)?;

    let content_type = match q.content_type {
        Some(ref ct) if !ct.trim().is_empty() => {
            // Validate the caller-supplied value so we do not panic on invalid
            // header bytes or enable response-header injection.
            axum::http::HeaderValue::from_str(ct)
                .map_err(|_| ApiError::InvalidArgument("invalid content_type".into()))?
                .to_str()
                .map_err(|_| ApiError::InvalidArgument("invalid content_type".into()))?
                .to_string()
        }
        _ => "application/octet-stream".to_string(),
    };
    // Artifact bytes are workflow-produced and the `content_type` override is
    // caller-chosen, so never let the browser render them inline from this
    // origin: force a download and disable MIME sniffing. Together these
    // defuse stored-XSS via e.g. `?content_type=text/html`.
    Ok((
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, content_type),
            (header::CONTENT_DISPOSITION, "attachment".to_string()),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff".to_string()),
        ],
        bytes,
    )
        .into_response())
}
