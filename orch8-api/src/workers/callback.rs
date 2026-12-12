use axum::{Json, extract::State, http::StatusCode};
use serde::Deserialize;
use utoipa::ToSchema;

use crate::{AppState, auth::OptionalTenant, error::ApiError};

#[derive(Deserialize, ToSchema)]
pub(crate) struct CompleteCallbackRequest {
    /// Opaque token delivered with the original claimed task.
    pub token: String,
    pub output: serde_json::Value,
}

#[utoipa::path(post, path = "/workers/callbacks/complete", tag = "workers",
    request_body = CompleteCallbackRequest,
    responses(
        (status = 200, description = "Callback output accepted or already recorded"),
        (status = 404, description = "Callback token not found, expired, or outside the caller's tenant"),
        (status = 409, description = "Callback task claim has changed"),
    )
)]
pub(crate) async fn complete(
    State(state): State<AppState>,
    tenant: OptionalTenant,
    Json(request): Json<CompleteCallbackRequest>,
) -> Result<StatusCode, ApiError> {
    let storage = state.storage.as_ref();
    let binding = storage
        .get_worker_callback(tenant.as_ref().map(|ctx| &ctx.tenant_id), &request.token)
        .await
        .map_err(|error| ApiError::from_storage(error, "worker callback"))?
        .ok_or_else(|| ApiError::NotFound("worker callback".into()))?;
    let task_id = binding.task_id;
    let owner = binding.tenant_id.clone();
    let claim = binding.claim.clone();
    let command = orch8_engine::worker_completion::CompleteCommand {
        report: orch8_engine::worker_completion::WorkerReport {
            tenant: Some(&owner),
            task_id,
            claim: &claim,
        },
        output: Ok(request.output),
        logs: &[],
        bound_browser: false,
        traceparent: None,
    };
    orch8_engine::worker_completion::complete_callback(
        &super::worker_completion_services(&state),
        command,
        binding,
    )
    .await
    .map_err(super::worker_command_error)?;
    Ok(StatusCode::OK)
}
