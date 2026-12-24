//! Checkpoint save/list/latest/prune handlers.

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use chrono::Utc;
use serde::Deserialize;
use utoipa::ToSchema;
use uuid::Uuid;

use orch8_types::ids::InstanceId;

use super::types::CountResponse;
use crate::AppState;
use crate::error::ApiError;

#[derive(Deserialize, ToSchema)]
pub struct SaveCheckpointRequest {
    pub(crate) checkpoint_data: serde_json::Value,
    /// Ownership epoch observed by the caller. Defaults to zero for local executions.
    #[serde(default)]
    pub(crate) expected_epoch: u64,
}

#[derive(Deserialize, ToSchema)]
pub struct PruneCheckpointsRequest {
    /// Number of most recent checkpoints to keep.
    pub(crate) keep: u32,
    /// Ownership epoch observed by the caller. Defaults to zero for local executions.
    #[serde(default)]
    pub(crate) expected_epoch: u64,
}

#[utoipa::path(post, path = "/instances/{id}/checkpoints", tag = "instances",
    params(("id" = Uuid, Path, description = "Instance ID")),
    request_body = SaveCheckpointRequest,
    responses(
        (status = 201, description = "Checkpoint saved", body = serde_json::Value),
        (status = 404, description = "Instance not found"),
        (status = 409, description = "Checkpoint write lost ownership authority"),
    )
)]
pub async fn save_checkpoint(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<Uuid>,
    Json(req): Json<SaveCheckpointRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let instance_id = InstanceId::from_uuid(id);

    let instance = state
        .storage
        .get_instance(instance_id)
        .await
        .map_err(|e| ApiError::from_storage(e, "instance"))?
        .ok_or_else(|| ApiError::NotFound(format!("instance {id}")))?;

    crate::auth::enforce_tenant_access(
        &tenant_ctx,
        &instance.tenant_id,
        &format!("instance {id}"),
    )?;

    let checkpoint = orch8_types::checkpoint::Checkpoint {
        id: Uuid::now_v7(),
        instance_id,
        checkpoint_data: req.checkpoint_data,
        created_at: Utc::now(),
    };

    if !async {
        state
            .storage
            .resources()?
            .save_checkpoint_at_epoch(&instance.tenant_id, req.expected_epoch, &checkpoint)
            .await
    }
    .await
    .map_err(|e| ApiError::from_storage(e, "checkpoint"))?
    {
        return Err(ApiError::Conflict(
            "checkpoint write ownership changed".into(),
        ));
    }

    Ok((
        StatusCode::CREATED,
        Json(serde_json::json!({ "id": checkpoint.id })),
    ))
}

#[derive(Deserialize)]
pub(crate) struct CheckpointListQuery {
    #[serde(default = "default_checkpoint_limit")]
    limit: u32,
}
const fn default_checkpoint_limit() -> u32 {
    100
}
const MAX_CHECKPOINT_LIMIT: u32 = 500;

#[utoipa::path(get, path = "/instances/{id}/checkpoints", tag = "instances",
    params(("id" = Uuid, Path, description = "Instance ID"), ("limit" = Option<u32>, Query)),
    responses((status = 200, description = "List of checkpoints", body = Vec<orch8_types::checkpoint::Checkpoint>))
)]
pub async fn list_checkpoints(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<Uuid>,
    Query(query): Query<CheckpointListQuery>,
) -> Result<impl IntoResponse, ApiError> {
    verify_read_access(&state, &tenant_ctx, id).await?;

    let limit = query.limit.min(MAX_CHECKPOINT_LIMIT);
    let checkpoints = async {
        state
            .storage
            .resources()?
            .list_checkpoints(InstanceId::from_uuid(id), limit)
            .await
    }
    .await
    .map_err(|e| ApiError::from_storage(e, "checkpoints"))?;

    Ok(Json(checkpoints))
}

#[utoipa::path(get, path = "/instances/{id}/checkpoints/latest", tag = "instances",
    params(("id" = Uuid, Path, description = "Instance ID")),
    responses(
        (status = 200, description = "Latest checkpoint", body = orch8_types::checkpoint::Checkpoint),
        (status = 404, description = "No checkpoint found"),
    )
)]
pub async fn get_latest_checkpoint(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<Uuid>,
) -> Result<impl IntoResponse, ApiError> {
    verify_read_access(&state, &tenant_ctx, id).await?;

    let checkpoint = async {
        state
            .storage
            .resources()?
            .get_latest_checkpoint(InstanceId::from_uuid(id))
            .await
    }
    .await
    .map_err(|e| ApiError::from_storage(e, "checkpoint"))?
    .ok_or_else(|| ApiError::NotFound(format!("checkpoint for instance {id}")))?;

    Ok(Json(checkpoint))
}

#[utoipa::path(get, path = "/instances/{id}/checkpoints/{checkpoint_id}", tag = "instances",
    params(("id" = Uuid, Path, description = "Instance ID"), ("checkpoint_id" = Uuid, Path, description = "Checkpoint ID")),
    responses(
        (status = 200, description = "Exact checkpoint", body = orch8_types::checkpoint::Checkpoint),
        (status = 404, description = "No checkpoint found for this instance"),
    )
)]
pub async fn get_checkpoint(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path((id, checkpoint_id)): Path<(Uuid, Uuid)>,
) -> Result<impl IntoResponse, ApiError> {
    verify_read_access(&state, &tenant_ctx, id).await?;
    let checkpoint = async {
        state
            .storage
            .resources()?
            .get_checkpoint(InstanceId::from_uuid(id), checkpoint_id)
            .await
    }
    .await
    .map_err(|e| ApiError::from_storage(e, "checkpoint"))?
    .ok_or_else(|| ApiError::NotFound(format!("checkpoint {checkpoint_id} for instance {id}")))?;
    Ok(Json(checkpoint))
}

async fn verify_read_access(
    state: &AppState,
    tenant_ctx: &crate::auth::OptionalTenant,
    id: Uuid,
) -> Result<(), ApiError> {
    let instance = state
        .storage
        .get_instance(InstanceId::from_uuid(id))
        .await
        .map_err(|e| ApiError::from_storage(e, "instance"))?
        .ok_or_else(|| ApiError::NotFound(format!("instance {id}")))?;
    crate::auth::enforce_tenant_access(tenant_ctx, &instance.tenant_id, &format!("instance {id}"))
}

#[utoipa::path(post, path = "/instances/{id}/checkpoints/prune", tag = "instances",
    params(("id" = Uuid, Path, description = "Instance ID")),
    request_body = PruneCheckpointsRequest,
    responses(
        (status = 200, description = "Pruned checkpoints", body = CountResponse),
        (status = 409, description = "Checkpoint write lost ownership authority"),
    )
)]
pub async fn prune_checkpoints(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<Uuid>,
    Json(req): Json<PruneCheckpointsRequest>,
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

    let count = async {
        state
            .storage
            .resources()?
            .prune_checkpoints_at_epoch(
                &instance.tenant_id,
                InstanceId::from_uuid(id),
                req.expected_epoch,
                req.keep,
            )
            .await
    }
    .await
    .map_err(|e| ApiError::from_storage(e, "checkpoints"))?
    .ok_or_else(|| ApiError::Conflict("checkpoint write ownership changed".into()))?;

    Ok(Json(CountResponse { count }))
}
