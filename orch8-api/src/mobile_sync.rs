use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use tracing::{debug, warn};

use orch8_storage::{MobileApprovalRequest, MobileCommand, MobileDevice, MobileInstanceStatus};

use crate::AppState;
use crate::error::ApiError;

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/mobile/sync", post(handle_sync))
        .route("/mobile/devices/register", post(register_device))
        .route(
            "/mobile/devices/{device_id}/runtime",
            post(register_device_runtime),
        )
        .route("/mobile/devices", get(list_devices))
        .route("/mobile/approvals", get(list_approvals))
        .route("/mobile/approvals/{id}/resolve", post(resolve_approval))
        .route("/mobile/status", get(list_status))
        .route("/mobile/commands", post(create_command))
}

// ---------------------------------------------------------------------------
// POST /mobile/sync
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct SyncRequest {
    device_id: String,
    #[serde(default)]
    status_updates: Vec<StatusUpdatePayload>,
    #[serde(default)]
    approval_requests: Vec<ApprovalRequestPayload>,
    #[serde(default)]
    step_delegations: Vec<StepDelegationPayload>,
    #[serde(default)]
    command_acks: Vec<String>,
}

#[derive(Deserialize)]
struct StatusUpdatePayload {
    instance_id: String,
    sequence_name: Option<String>,
    state: String,
    current_step: Option<String>,
    handler: Option<String>,
    timestamp: String,
    context_summary: Option<serde_json::Value>,
    steps: Option<serde_json::Value>,
}

#[derive(Deserialize)]
struct ApprovalRequestPayload {
    instance_id: String,
    block_id: String,
    sequence_name: Option<String>,
    prompt: Option<String>,
    choices: Option<serde_json::Value>,
    store_as: Option<String>,
    timeout_seconds: Option<i64>,
    metadata: Option<serde_json::Value>,
}

/// Why a `step_delegations` entry fails while credential resolution is off.
const CREDENTIAL_RESOLUTION_DISABLED: &str = "server-side credential resolution for mobile \
    step delegations is disabled (ORCH8_MOBILE_SYNC_RESOLVE_CREDENTIALS)";

#[derive(Deserialize)]
struct StepDelegationPayload {
    request_id: String,
    instance_id: String,
    block_id: String,
    handler: String,
    params: serde_json::Value,
}

#[derive(Serialize)]
struct SyncResponse {
    commands: Vec<CommandPayload>,
    sync_interval_secs: u32,
}

#[derive(Serialize)]
struct CommandPayload {
    id: String,
    #[serde(rename = "type")]
    command_type: String,
    payload: serde_json::Value,
}

#[allow(clippy::too_many_lines)]
async fn handle_sync(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    binding: crate::browser_sessions::OptionalBinding,
    Json(req): Json<SyncRequest>,
) -> Result<impl IntoResponse, ApiError> {
    const MAX_SYNC_ITEMS_PER_ARRAY: usize = 500;

    // A device session syncs only its own device, and never asks the server
    // to resolve credentials (`step_delegations` would hand it the tenant's
    // resolved secrets; the SDK does not use it).
    crate::device_sessions::enforce_bound_device(&binding, &req.device_id)?;
    if crate::browser_sessions::device_binding(&binding).is_some()
        && !req.step_delegations.is_empty()
    {
        return Err(ApiError::Forbidden(
            "device sessions may not request credential-resolving step delegations".into(),
        ));
    }

    let tenant_id = tenant_ctx
        .as_ref()
        .map(|axum::Extension(ctx)| ctx.tenant_id.to_string())
        .unwrap_or_default();
    if req.status_updates.len() > MAX_SYNC_ITEMS_PER_ARRAY
        || req.approval_requests.len() > MAX_SYNC_ITEMS_PER_ARRAY
        || req.step_delegations.len() > MAX_SYNC_ITEMS_PER_ARRAY
        || req.command_acks.len() > MAX_SYNC_ITEMS_PER_ARRAY
    {
        return Err(ApiError::InvalidArgument(format!(
            "sync arrays must each contain at most {MAX_SYNC_ITEMS_PER_ARRAY} items"
        )));
    }

    // A malformed timestamp used to be stored verbatim on SQLite but fail the
    // whole sync with a 500 on Postgres, so the device retried the same
    // poisoned batch forever. Reject it up front, naming the offending item.
    for (index, update) in req.status_updates.iter().enumerate() {
        if chrono::DateTime::parse_from_rfc3339(&update.timestamp).is_err() {
            return Err(ApiError::InvalidArgument(format!(
                "status_updates[{index}].timestamp must be an RFC 3339 timestamp"
            )));
        }
    }

    let storage = &state.storage;

    // Verify the caller owns the target device BEFORE touching any
    // device-scoped state. Without this a tenant-A key could pull tenant-B's
    // pending command queue — whose `step_result` payloads carry resolved
    // credentials — and ack/delete B's commands. Same fall-open convention as
    // `create_command`: an empty tenant (insecure mode / root key without
    // X-Tenant-Id) skips the scope check.
    if !tenant_id.is_empty() {
        let device = async {
            storage
                .mobile_sync()?
                .get_mobile_device(&req.device_id)
                .await
        }
        .await
        .map_err(|e| ApiError::from_storage(e, "mobile_devices"))?;
        let owned = device.is_some_and(|d| d.tenant_id == tenant_id);
        if !owned {
            return Err(ApiError::NotFound(format!(
                "device {} not found",
                req.device_id
            )));
        }
    }

    let statuses: Vec<MobileInstanceStatus> = req
        .status_updates
        .iter()
        .map(|update| MobileInstanceStatus {
            device_id: req.device_id.clone(),
            instance_id: update.instance_id.clone(),
            sequence_name: update.sequence_name.clone(),
            state: update.state.clone(),
            current_step: update.current_step.clone(),
            handler: update.handler.clone(),
            context_summary: update
                .context_summary
                .as_ref()
                .map(std::string::ToString::to_string),
            steps: update.steps.as_ref().map(std::string::ToString::to_string),
            updated_at: update.timestamp.clone(),
        })
        .collect();
    // One transaction: a delayed retry cannot overwrite newer state, and the
    // 500-row worst case is a single round trip instead of 500 autocommits.
    async {
        storage
            .mobile_sync()?
            .upsert_mobile_instance_status_batch(&statuses)
            .await
    }
    .await
    .map_err(|e| ApiError::from_storage(e, "mobile_instance_status"))?;

    let approvals: Vec<MobileApprovalRequest> = req
        .approval_requests
        .iter()
        .map(|approval| MobileApprovalRequest {
            id: uuid::Uuid::new_v4().to_string(),
            device_id: req.device_id.clone(),
            tenant_id: tenant_id.clone(),
            instance_id: approval.instance_id.clone(),
            block_id: approval.block_id.clone(),
            sequence_name: approval.sequence_name.clone(),
            prompt: approval.prompt.clone(),
            choices: approval
                .choices
                .as_ref()
                .map(std::string::ToString::to_string),
            store_as: approval.store_as.clone(),
            timeout_secs: approval.timeout_seconds,
            metadata: approval
                .metadata
                .as_ref()
                .map(std::string::ToString::to_string),
            state: "pending".into(),
            resolution: None,
            created_at: String::new(),
            resolved_at: None,
        })
        .collect();
    async {
        storage
            .mobile_sync()?
            .insert_mobile_approvals_batch(&approvals)
            .await
    }
    .await
    .map_err(|e| ApiError::from_storage(e, "mobile_approval_requests"))?;

    // Process step delegations — device asks server to resolve credentials
    // and execute steps that require secrets. Results come back as commands.
    //
    // Opt-in (`ORCH8_MOBILE_SYNC_RESOLVE_CREDENTIALS`): the caller is a
    // device credential that ships inside an app, and this would hand it the
    // plaintext of any tenant secret it names. Disabled, each delegation is
    // answered with a failed `step_result` and the rest of the sync proceeds.
    for delegation in &req.step_delegations {
        let mut params = delegation.params.clone();
        let resolved = if state.mobile_sync_resolve_credentials {
            orch8_engine::credentials::resolve_in_value(storage.as_ref(), &tenant_id, &mut params)
                .await
                .map_err(|e| e.to_string())
        } else {
            Err(CREDENTIAL_RESOLUTION_DISABLED.to_owned())
        };
        if let Err(e) = resolved {
            warn!(
                request_id = %delegation.request_id,
                error = %e,
                "credential resolution failed for delegated step"
            );
            let error_cmd = MobileCommand {
                id: step_result_command_id(&req.device_id, &delegation.request_id),
                device_id: req.device_id.clone(),
                command_type: "step_result".into(),
                payload: serde_json::json!({
                    "request_id": delegation.request_id,
                    "instance_id": delegation.instance_id,
                    "block_id": delegation.block_id,
                    "success": false,
                    "error": format!("credential resolution failed: {e}"),
                })
                .to_string(),
                created_at: String::new(),
                acked_at: None,
            };
            async {
                storage
                    .mobile_sync()?
                    .create_mobile_command_if_absent(&error_cmd)
                    .await
            }
            .await
            .map_err(|e| ApiError::from_storage(e, "mobile_commands"))?;
            continue;
        }

        // Create a step_result command with the resolved params.
        // The mobile device will execute the step handler with these
        // resolved params (secrets are only in transit, never stored on device).
        let result_cmd = MobileCommand {
            id: step_result_command_id(&req.device_id, &delegation.request_id),
            device_id: req.device_id.clone(),
            command_type: "step_result".into(),
            payload: serde_json::json!({
                "request_id": delegation.request_id,
                "instance_id": delegation.instance_id,
                "block_id": delegation.block_id,
                "handler": delegation.handler,
                "resolved_params": params,
                "success": true,
            })
            .to_string(),
            created_at: String::new(),
            acked_at: None,
        };
        async {
            storage
                .mobile_sync()?
                .create_mobile_command_if_absent(&result_cmd)
                .await
        }
        .await
        .map_err(|e| ApiError::from_storage(e, "mobile_commands"))?;
    }

    if !req.command_acks.is_empty() {
        async {
            storage
                .mobile_sync()?
                .ack_mobile_commands(&req.device_id, &req.command_acks)
                .await
        }
        .await
        .map_err(|e| ApiError::from_storage(e, "mobile_commands"))?;
        // Wake rows are tenant-scoped; correlate acks only within the
        // device's own tenant (resolved from the registration when the
        // caller carries no tenant, e.g. insecure mode / root key).
        let ack_tenant = if tenant_id.is_empty() {
            async {
                storage
                    .mobile_sync()?
                    .get_mobile_device(&req.device_id)
                    .await
            }
            .await
            .map_err(|e| ApiError::from_storage(e, "mobile_devices"))?
            .map(|device| device.tenant_id)
        } else {
            Some(tenant_id.clone())
        };
        if let Some(ack_tenant) = ack_tenant {
            storage
                .record_command_acks(
                    &ack_tenant,
                    &req.device_id,
                    &req.command_acks,
                    chrono::Utc::now(),
                )
                .await
                .map_err(|error| {
                    ApiError::Internal(format!("push wake acknowledgements: {error}"))
                })?;
        }
    }

    let pending = async {
        storage
            .mobile_sync()?
            .fetch_pending_commands(&req.device_id, 50)
            .await
    }
    .await
    .map_err(|e| ApiError::from_storage(e, "mobile_commands"))?;

    async {
        storage
            .mobile_sync()?
            .update_device_last_sync(&req.device_id)
            .await
    }
    .await
    .map_err(|e| ApiError::from_storage(e, "mobile_devices"))?;

    let sync_interval_secs = if pending.is_empty() { 30 } else { 5 };

    // A command whose payload cannot be read (undecryptable, corrupt JSON) is
    // skipped, logged and counted; failing the whole response would wedge
    // every sync of the device until the row aged out (7 days).
    let commands = readable_commands(pending);

    debug!(
        device_id = %req.device_id,
        status_count = req.status_updates.len(),
        approval_count = req.approval_requests.len(),
        commands_delivered = commands.len(),
        "mobile sync"
    );

    Ok(Json(SyncResponse {
        commands,
        sync_interval_secs,
    }))
}

/// Deterministic id of the `step_result` command answering a delegation: a
/// retried sync (same `request_id`) maps to the same row instead of minting a
/// fresh command, which would carry the resolved params a second time.
fn step_result_command_id(device_id: &str, request_id: &str) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(b"orch8/mobile-step-result/v1\0");
    hasher.update(device_id.as_bytes());
    hasher.update([0]);
    hasher.update(request_id.as_bytes());
    let digest = hasher.finalize();
    let mut bytes = [0_u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    uuid::Builder::from_random_bytes(bytes)
        .into_uuid()
        .to_string()
}

/// Parse pending commands, dropping (with a log line and a metric) any whose
/// payload is unreadable.
fn readable_commands(pending: Vec<MobileCommand>) -> Vec<CommandPayload> {
    pending
        .into_iter()
        .filter_map(|cmd| {
            if cmd.payload == orch8_storage::UNREADABLE_COMMAND_PAYLOAD {
                warn!(command_id = %cmd.id, device_id = %cmd.device_id, "skipping mobile command: payload could not be decrypted");
                orch8_engine::metrics::inc_with(
                    orch8_engine::metrics::MOBILE_COMMANDS_SKIPPED,
                    &[("reason", "decrypt")],
                );
                return None;
            }
            match serde_json::from_str(&cmd.payload) {
                Ok(payload) => Some(CommandPayload {
                    id: cmd.id,
                    command_type: cmd.command_type,
                    payload,
                }),
                Err(error) => {
                    warn!(command_id = %cmd.id, device_id = %cmd.device_id, %error, "skipping mobile command: corrupt payload");
                    orch8_engine::metrics::inc_with(
                        orch8_engine::metrics::MOBILE_COMMANDS_SKIPPED,
                        &[("reason", "parse")],
                    );
                    None
                }
            }
        })
        .collect()
}

/// Persist a server→device command together with its push wake. Wakes are
/// enqueued even while the Noop provider is active: they drain once a real
/// provider is configured, and the outbox worker's retention sweep prunes
/// stale undelivered rows so the table stays bounded either way.
async fn enqueue_command(
    state: &AppState,
    command: &MobileCommand,
    tenant_id: &str,
) -> Result<(), ApiError> {
    async {
        state
            .storage
            .mobile_sync()?
            .create_mobile_command_with_wake(command, tenant_id, chrono::Utc::now())
            .await
    }
    .await
    .map(|_| ())
    .map_err(|e| ApiError::from_storage(e, "mobile_commands"))
}

// ---------------------------------------------------------------------------
// POST /mobile/devices/register
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct RegisterDeviceRequest {
    device_id: String,
    push_token: Option<String>,
    platform: String,
    app_version: Option<String>,
}

async fn register_device(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    binding: crate::browser_sessions::OptionalBinding,
    Json(req): Json<RegisterDeviceRequest>,
) -> Result<impl IntoResponse, ApiError> {
    crate::device_sessions::enforce_bound_device(&binding, &req.device_id)?;
    let tenant_id = tenant_ctx
        .as_ref()
        .map(|axum::Extension(ctx)| ctx.tenant_id.to_string())
        .unwrap_or_default();

    // `register_mobile_device` upserts on the `device_id` primary key, so
    // without an owner check tenant A could re-register tenant B's device_id
    // and hijack its push token / notification stream. Reject when the id is
    // already claimed by a different tenant. Fall open only in insecure/root
    // mode (empty tenant), matching the rest of this module.
    if !tenant_id.is_empty() {
        let existing = async {
            state
                .storage
                .mobile_sync()?
                .get_mobile_device(&req.device_id)
                .await
        }
        .await
        .map_err(|e| ApiError::from_storage(e, "mobile_devices"))?;
        if let Some(existing) = existing
            && existing.tenant_id != tenant_id
        {
            return Err(ApiError::Conflict(format!(
                "device {} is already registered to another tenant",
                req.device_id
            )));
        }
    }

    let device = MobileDevice {
        device_id: req.device_id.clone(),
        tenant_id,
        push_token: req.push_token,
        platform: req.platform,
        app_version: req.app_version,
        active: true,
        last_sync_at: None,
        registered_at: String::new(),
    };

    async {
        state
            .storage
            .mobile_sync()?
            .register_mobile_device(&device)
            .await
    }
    .await
    .map_err(|e| ApiError::from_storage(e, "mobile_devices"))?;

    debug!(device_id = %req.device_id, "mobile device registered");
    Ok(StatusCode::CREATED)
}

#[derive(Deserialize)]
struct RegisterDeviceRuntimeRequest {
    capabilities: orch8_types::continuity::RuntimeCapabilities,
}

async fn register_device_runtime(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    binding: crate::browser_sessions::OptionalBinding,
    Path(device_id): Path<String>,
    Json(mut req): Json<RegisterDeviceRuntimeRequest>,
) -> Result<impl IntoResponse, ApiError> {
    crate::device_sessions::enforce_bound_device(&binding, &device_id)?;
    if let Some(binding) = crate::browser_sessions::device_binding(&binding) {
        crate::device_sessions::clamp_advertisement(binding, &mut req.capabilities)?;
    }
    let device = async {
        state
            .storage
            .mobile_sync()?
            .get_mobile_device(&device_id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "mobile_devices"))?
    .ok_or_else(|| ApiError::NotFound(format!("device {device_id}")))?;
    crate::auth::enforce_tenant_access(
        &tenant_ctx,
        &orch8_types::ids::TenantId::unchecked(&device.tenant_id),
        "mobile device",
    )?;
    if req.capabilities.kind != orch8_types::continuity::RuntimeKind::Mobile {
        return Err(ApiError::InvalidArgument(
            "a mobile device runtime must use kind `mobile`".into(),
        ));
    }
    let device_fact = format!("device:{device_id}");
    if !req.capabilities.hardware.contains(&device_fact) {
        req.capabilities.hardware.push(device_fact);
    }
    let now = chrono::Utc::now();
    crate::continuity::validate_runtime_registration(&req.capabilities, now)?;
    let tenant_id = orch8_types::ids::TenantId::unchecked(device.tenant_id);
    async {
        state
            .storage
            .continuity()?
            .upsert_runtime_capabilities(&tenant_id, &req.capabilities)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "runtime capabilities"))?;
    debug!(
        device_id = %device_id,
        runtime_id = %req.capabilities.runtime_id,
        "mobile device joined runtime capability mesh"
    );
    Ok((StatusCode::CREATED, Json(req.capabilities)))
}

// ---------------------------------------------------------------------------
// GET /mobile/devices
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct ListDevicesQuery {
    tenant_id: Option<String>,
    device_id: Option<String>,
    #[serde(default = "default_limit")]
    limit: u32,
}

async fn list_devices(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Query(params): Query<ListDevicesQuery>,
) -> Result<impl IntoResponse, ApiError> {
    let tenant_id = tenant_ctx
        .as_ref()
        .map(|axum::Extension(ctx)| ctx.tenant_id.to_string())
        .or(params.tenant_id);

    if let Some(device_id) = params.device_id {
        let tenant = tenant_id
            .as_deref()
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| ApiError::InvalidArgument("Device lookup requires a tenant".into()))?;
        if device_id.trim().is_empty()
            || device_id.contains('\0')
            || device_id.encode_utf16().count() > 512
        {
            return Err(ApiError::InvalidArgument("Invalid exact device ID".into()));
        }
        let item = async {
            state
                .storage
                .mobile_sync()?
                .get_mobile_device(&device_id)
                .await
        }
        .await
        .map_err(|e| ApiError::from_storage(e, "mobile_device"))?
        .filter(|device| device.tenant_id == tenant && device.device_id == device_id)
        .map(|device| {
            serde_json::json!({
                "device_id": device.device_id,
                "tenant_id": device.tenant_id,
                "platform": device.platform,
                "app_version": device.app_version,
                "active": device.active,
                "last_sync_at": device.last_sync_at,
                "registered_at": device.registered_at,
                "has_push_token": device.push_token.is_some_and(|token| !token.is_empty()),
            })
        });
        let items: Vec<_> = item.into_iter().collect();
        return Ok(Json(serde_json::json!({
            "selection": { "tenant_id": tenant, "device_id": device_id },
            "total": items.len(),
            "items": items,
        })));
    }

    let items = async {
        state
            .storage
            .mobile_sync()?
            .list_mobile_devices(tenant_id.as_deref(), params.limit.min(500))
            .await
    }
    .await
    .map_err(|e| ApiError::from_storage(e, "mobile_devices"))?;

    Ok(Json(serde_json::json!({
        "items": items,
        "total": items.len(),
    })))
}

// ---------------------------------------------------------------------------
// GET /mobile/approvals
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct ListApprovalsQuery {
    tenant_id: Option<String>,
    state: Option<String>,
    #[serde(default = "default_limit")]
    limit: u32,
    #[serde(default)]
    offset: u64,
}

const fn default_limit() -> u32 {
    100
}

async fn list_approvals(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Query(params): Query<ListApprovalsQuery>,
) -> Result<impl IntoResponse, ApiError> {
    let tenant_id = tenant_ctx
        .as_ref()
        .map(|axum::Extension(ctx)| ctx.tenant_id.to_string())
        .or(params.tenant_id);

    i64::try_from(params.offset).map_err(|_| {
        ApiError::InvalidArgument("Mobile approval offset exceeds supported range".into())
    })?;
    let limit = params.limit.min(500);
    let mut items = async {
        state
            .storage
            .mobile_sync()?
            .list_mobile_approvals_page(
                tenant_id.as_deref(),
                params.state.as_deref(),
                if limit == 0 { 0 } else { limit + 1 },
                params.offset,
            )
            .await
    }
    .await
    .map_err(|e| ApiError::from_storage(e, "mobile_approval_requests"))?;

    let has_more = items.len() > limit as usize;
    items.truncate(limit as usize);
    let scanned_count = items.len();
    let next_offset = has_more.then(|| params.offset + scanned_count as u64);
    Ok(Json(serde_json::json!({
        "items": items,
        "total": items.len(),
        "scanned_count": scanned_count,
        "next_offset": next_offset,
    })))
}

// ---------------------------------------------------------------------------
// POST /mobile/approvals/{id}/resolve
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct ResolveApprovalRequest {
    output: serde_json::Value,
}

async fn resolve_approval(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<String>,
    Json(req): Json<ResolveApprovalRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let tenant_id = tenant_ctx
        .as_ref()
        .map(|axum::Extension(ctx)| ctx.tenant_id.to_string())
        .unwrap_or_default();

    // Fetch the approval first (read-only) to verify existence and tenant
    // ownership BEFORE performing the irreversible DB mutation. This prevents
    // a cross-tenant attacker from resolving approvals they don't own.
    let approval = async { state.storage.mobile_sync()?.get_mobile_approval(&id).await }
        .await
        .map_err(|e| ApiError::from_storage(e, "mobile_approval_requests"))?;

    let Some(ref approval) = approval else {
        return Err(ApiError::NotFound(format!(
            "approval {id} not found or already resolved"
        )));
    };

    if approval.state != "pending" {
        return Err(ApiError::NotFound(format!(
            "approval {id} not found or already resolved"
        )));
    }

    if !tenant_id.is_empty() && approval.tenant_id != tenant_id {
        return Err(ApiError::NotFound(format!(
            "approval {id} not found or already resolved"
        )));
    }

    // Tenant ownership verified — now perform the DB mutation.
    let resolution = req.output.to_string();

    let approval = async {
        state
            .storage
            .mobile_sync()?
            .resolve_mobile_approval(&id, &resolution)
            .await
    }
    .await
    .map_err(|e| ApiError::from_storage(e, "mobile_approval_requests"))?;

    let Some(approval) = approval else {
        // Could happen if the approval was concurrently resolved between
        // the get and the update — treat as already resolved.
        return Err(ApiError::NotFound(format!(
            "approval {id} not found or already resolved"
        )));
    };

    let command_payload = serde_json::json!({
        "instance_id": approval.instance_id,
        "block_id": approval.block_id,
        "step_name": approval.block_id,
        "output": req.output,
    });

    let command = MobileCommand {
        id: uuid::Uuid::new_v4().to_string(),
        device_id: approval.device_id.clone(),
        command_type: "complete_step".into(),
        payload: command_payload.to_string(),
        created_at: String::new(),
        acked_at: None,
    };

    enqueue_command(&state, &command, &approval.tenant_id).await?;

    debug!(approval_id = %id, device_id = %approval.device_id, "approval resolved");
    Ok(StatusCode::OK)
}

// ---------------------------------------------------------------------------
// GET /mobile/status
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct ListStatusQuery {
    tenant_id: Option<String>,
    device_id: Option<String>,
    #[serde(default = "default_limit")]
    limit: u32,
}

async fn list_status(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Query(params): Query<ListStatusQuery>,
) -> Result<impl IntoResponse, ApiError> {
    let tenant_id = tenant_ctx
        .as_ref()
        .map(|axum::Extension(ctx)| ctx.tenant_id.to_string())
        .or(params.tenant_id);

    let items = async {
        state
            .storage
            .mobile_sync()?
            .list_mobile_instance_status(
                tenant_id.as_deref(),
                params.device_id.as_deref(),
                params.limit.min(500),
            )
            .await
    }
    .await
    .map_err(|e| ApiError::from_storage(e, "mobile_instance_status"))?;

    Ok(Json(serde_json::json!({
        "items": items,
        "total": items.len(),
    })))
}

// ---------------------------------------------------------------------------
// POST /mobile/commands
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct CreateCommandRequest {
    device_id: String,
    command_type: String,
    payload: serde_json::Value,
}

async fn create_command(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Json(req): Json<CreateCommandRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let tenant_id = tenant_ctx
        .as_ref()
        .map(|axum::Extension(ctx)| ctx.tenant_id.to_string())
        .unwrap_or_default();

    // Verify the caller owns the target device BEFORE enqueuing anything —
    // without this check any tenant could inject commands (including
    // `complete_step`) into another tenant's device queue. Same fall-open
    // convention as `resolve_approval`: an empty tenant (insecure mode /
    // root key without X-Tenant-Id) skips the scope check.
    let device = async {
        state
            .storage
            .mobile_sync()?
            .get_mobile_device(&req.device_id)
            .await
    }
    .await
    .map_err(|e| ApiError::from_storage(e, "mobile_devices"))?
    .ok_or_else(|| ApiError::NotFound(format!("device {} not found", req.device_id)))?;
    if !tenant_id.is_empty() && device.tenant_id != tenant_id {
        return Err(ApiError::NotFound(format!(
            "device {} not found",
            req.device_id
        )));
    }

    let command = MobileCommand {
        id: uuid::Uuid::new_v4().to_string(),
        device_id: req.device_id.clone(),
        command_type: req.command_type,
        payload: req.payload.to_string(),
        created_at: String::new(),
        acked_at: None,
    };

    enqueue_command(&state, &command, &device.tenant_id).await?;

    Ok(StatusCode::CREATED)
}
