//! Audit log listing for an instance.

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::response::IntoResponse;
use serde::Deserialize;
use uuid::Uuid;

use orch8_types::ids::InstanceId;

use crate::AppState;
use crate::error::ApiError;

#[derive(Deserialize)]
pub(crate) struct AuditQuery {
    #[serde(default = "default_audit_limit")]
    limit: u32,
}

const fn default_audit_limit() -> u32 {
    200
}

const MAX_AUDIT_LIMIT: u32 = 1000;

#[utoipa::path(
    get,
    path = "/instances/{id}/audit",
    params(("id" = Uuid, Path, description = "Instance ID"), ("limit" = Option<u32>, Query)),
    responses((status = 200, body = Vec<orch8_types::audit::AuditLogEntry>))
)]
pub async fn list_audit_log(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<Uuid>,
    Query(query): Query<AuditQuery>,
) -> Result<impl IntoResponse, ApiError> {
    // Verify instance belongs to caller's tenant
    let instance = state
        .storage
        .get_instance(InstanceId::from_uuid(id))
        .await
        .map_err(|e| ApiError::from_storage(e, "instance"))?
        .ok_or_else(|| ApiError::NotFound(format!("instance {id}")))?;
    crate::auth::enforce_tenant_access(
        &tenant_ctx,
        &instance.tenant_id,
        &format!("instance {id}"),
    )?;

    let entries = state
        .storage
        .list_audit_log(InstanceId::from_uuid(id), query.limit.min(MAX_AUDIT_LIMIT))
        .await
        .map_err(|e| ApiError::from_storage(e, "audit_log"))?;
    Ok(Json(entries))
}
