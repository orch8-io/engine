//! Event-driven triggers: inbound webhooks that create instances on POST.
//!
//! Each trigger maps a URL path + sequence name. When an HTTP POST hits the
//! trigger endpoint, a new instance is created with the request body as
//! initial context data.
//!
//! Trigger management: CRUD via `/triggers` endpoints.
//! Trigger invocation: `POST /triggers/{slug}/fire`
//!
//! Polling triggers (`trigger_type: "activepieces_poll"`) are fired by the
//! engine's poll loop instead of inbound HTTP. Their `config` is validated
//! at creation (see [`orch8_engine::ap_poll::parse_config`]) and
//! `GET /triggers/{slug}` additionally returns a `poll_state` field with the
//! cursor, `last_error`, and `consecutive_failures` bookkeeping.

use axum::Router;
use axum::extract::{Json, Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{delete, get, patch, post};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use orch8_types::error::StorageError;
use orch8_types::ids::{Namespace, TenantId};
use orch8_types::redaction::RedactionPolicy;
use orch8_types::trigger::{TriggerDef, TriggerInventoryEntry, TriggerType};

use crate::AppState;
use crate::error::ApiError;

mod removal;
pub(crate) use removal::{__path_remove_reviewed_trigger, remove_reviewed_trigger};
mod settings;
pub(crate) use settings::{__path_update_trigger_settings, update_trigger_settings};
mod target;
pub(crate) use target::{__path_retarget_trigger, retarget_trigger};

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/triggers", get(list_triggers).post(create_trigger))
        .route("/triggers/{slug}", get(get_trigger).delete(delete_trigger))
        .route("/triggers/{slug}/fire", post(fire_trigger))
        .route("/triggers/{slug}/target", patch(retarget_trigger))
        .route("/triggers/{slug}/settings", patch(update_trigger_settings))
        .route("/triggers/{slug}/reviewed", delete(remove_reviewed_trigger))
}

#[derive(Serialize, Deserialize, ToSchema)]
pub struct CreateTriggerRequest {
    pub slug: String,
    pub sequence_name: String,
    #[serde(default)]
    pub version: Option<i32>,
    pub tenant_id: String,
    #[serde(default = "orch8_types::serde_defaults::default_namespace")]
    pub namespace: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret: Option<String>,
    #[serde(default)]
    pub trigger_type: TriggerType,
    #[serde(default)]
    pub config: serde_json::Value,
}

#[derive(Debug, Deserialize)]
pub struct TriggerQuery {
    #[serde(default)]
    pub tenant_id: Option<String>,
    #[serde(default = "default_limit")]
    pub limit: u32,
    pub view: Option<String>,
    pub after: Option<String>,
    pub search: Option<String>,
    pub page_size: Option<u32>,
}

fn default_limit() -> u32 {
    100
}

const MAX_TRIGGER_SECRET_BYTES: usize = 256 * 1024;

fn redact_trigger_config(mut trigger: TriggerDef) -> TriggerDef {
    trigger.config = RedactionPolicy::default().redacted(&trigger.config);
    trigger
}

fn validate_trigger_config(
    kind: &TriggerType,
    config: &serde_json::Value,
    has_secret: bool,
) -> Result<(), ApiError> {
    // Provider signature presets must be well-formed and only make sense on
    // public webhook triggers.
    match crate::webhook_verify::VerifyConfig::from_trigger_config(config) {
        Ok(Some(_)) if *kind != TriggerType::Webhook => {
            return Err(ApiError::InvalidArgument(
                "config.verify is only valid on webhook triggers".into(),
            ));
        }
        Ok(Some(cfg)) if cfg.secret_ref.is_none() && !has_secret => {
            return Err(ApiError::InvalidArgument(
                "config.verify needs a secret_ref (credentials://id[/field]) or a trigger secret"
                    .into(),
            ));
        }
        Ok(_) => {}
        Err(e) => {
            return Err(ApiError::InvalidArgument(format!(
                "invalid config.verify: {e}"
            )));
        }
    }
    // Polling triggers carry a structured config (piece, trigger, schedule);
    // reject malformed configs here so the engine's poll loop never sees one.
    if *kind == TriggerType::ActivepiecesPoll {
        orch8_engine::ap_poll::parse_config(config).map_err(|e| {
            ApiError::InvalidArgument(format!("invalid activepieces_poll config: {e}"))
        })?;
    }

    // Message-source triggers (kafka, sqs, pubsub, redis_streams,
    // postgres_rows) carry structured configs; reject malformed ones up front
    // so the listener never starts against an invalid config.
    orch8_engine::trigger_sources::validate_config(kind, config)
        .map_err(|e| ApiError::InvalidArgument(format!("invalid {kind} config: {e}")))?;

    Ok(())
}

#[utoipa::path(post, path = "/triggers", tag = "triggers",
    request_body = CreateTriggerRequest,
    responses(
        (status = 201, description = "Trigger created", body = orch8_types::trigger::TriggerDef),
        (status = 400, description = "Invalid input"),
    )
)]
pub(crate) async fn create_trigger(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Json(body): Json<CreateTriggerRequest>,
) -> Result<impl IntoResponse, ApiError> {
    if body.slug.is_empty() || body.sequence_name.is_empty() {
        return Err(ApiError::InvalidArgument(
            "slug and sequence_name are required".into(),
        ));
    }
    if body.slug.len() > 255 {
        return Err(ApiError::InvalidArgument(
            "slug must not exceed 255 characters".into(),
        ));
    }
    if body.sequence_name.len() > 255 {
        return Err(ApiError::InvalidArgument(
            "sequence_name must not exceed 255 characters".into(),
        ));
    }
    if body.secret.as_ref().is_some_and(String::is_empty) {
        return Err(ApiError::InvalidArgument(
            "trigger secret cannot be empty; omit the field to leave the trigger unauthenticated"
                .into(),
        ));
    }
    if body
        .secret
        .as_ref()
        .is_some_and(|secret| secret.len() > MAX_TRIGGER_SECRET_BYTES)
    {
        return Err(ApiError::PayloadTooLarge(
            "trigger secret exceeds 256 KiB".into(),
        ));
    }
    validate_trigger_config(&body.trigger_type, &body.config, body.secret.is_some())?;

    let tenant_id = crate::auth::enforce_tenant_create(
        &tenant_ctx,
        &TenantId::unchecked(body.tenant_id.clone()),
    )?;

    // Verify the target sequence exists and belongs to the caller's tenant.
    let namespace = Namespace::new(body.namespace.clone());
    let sequence = state
        .storage
        .get_sequence_by_name(&tenant_id, &namespace, &body.sequence_name, body.version)
        .await
        .map_err(|e| ApiError::from_storage(e, "sequence"))?
        .ok_or_else(|| {
            ApiError::NotFound(format!(
                "sequence {} in namespace {}",
                body.sequence_name, body.namespace
            ))
        })?;
    if sequence.tenant_id != tenant_id {
        return Err(ApiError::Forbidden(
            "sequence does not belong to the caller's tenant".into(),
        ));
    }

    let existing = state
        .storage
        .list_triggers(Some(&tenant_id), 201)
        .await
        .map_err(|e| ApiError::from_storage(e, "trigger"))?;
    if existing.len() >= 200 {
        return Err(ApiError::InvalidArgument(
            "tenant has reached the maximum of 200 triggers".into(),
        ));
    }

    let now = chrono::Utc::now();
    let trigger = TriggerDef {
        slug: body.slug,
        sequence_name: body.sequence_name,
        version: body.version,
        tenant_id,
        namespace: body.namespace,
        enabled: true,
        secret: body.secret.map(orch8_types::config::SecretString::new),
        trigger_type: body.trigger_type,
        config: body.config,
        created_at: now,
        updated_at: now,
    };

    state
        .storage
        .create_trigger(&trigger)
        .await
        .map_err(|e| ApiError::from_storage(e, "trigger"))?;

    Ok((StatusCode::CREATED, Json(redact_trigger_config(trigger))))
}

#[derive(Serialize, ToSchema)]
pub(crate) struct TriggerInventoryPage {
    items: Vec<TriggerInventoryEntry>,
    after: Option<String>,
    search: Option<String>,
    page_size: u32,
    next_after: Option<String>,
}

#[utoipa::path(get, path = "/triggers", tag = "triggers",
    params(
        ("tenant_id" = Option<String>, Query, description = "Filter by tenant"),
        ("view" = Option<String>, Query, description = "Use page for metadata-only cursor paging"),
        ("after" = Option<String>, Query, description = "Exclusive slug cursor from next_after"),
        ("search" = Option<String>, Query, description = "Case-sensitive substring across slug, sequence, namespace and type"),
        ("page_size" = Option<u32>, Query, description = "Number of rows from 1 to 200 for view=page")
    ),
    responses(
        (status = 200, description = "Legacy trigger list or tenant-scoped metadata page", body = inline(TriggerListResponse)),
        (status = 400, description = "Invalid inventory selectors"),
    )
)]
pub(crate) async fn list_triggers(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Query(query): Query<TriggerQuery>,
) -> Result<Json<TriggerListResponse>, ApiError> {
    let tenant_ref = crate::auth::scoped_tenant_id(&tenant_ctx, query.tenant_id.as_deref());
    if query.view.as_deref() == Some("page") {
        let tenant = tenant_ref.as_ref().ok_or_else(|| {
            ApiError::InvalidArgument("paged trigger inventory requires a tenant".into())
        })?;
        let page_size = query.page_size.unwrap_or(50);
        if !(1..=200).contains(&page_size)
            || query
                .after
                .as_ref()
                .is_some_and(|value| value.is_empty() || value.len() > 255)
            || query
                .search
                .as_ref()
                .is_some_and(|value| value.is_empty() || value.len() > 255 || value.contains('\0'))
        {
            return Err(ApiError::InvalidArgument(
                "invalid trigger page or search selectors".into(),
            ));
        }
        let result = state
            .storage
            .list_trigger_inventory(
                tenant,
                query.after.as_deref(),
                query.search.as_deref(),
                page_size + 1,
            )
            .await;
        match result {
            Ok(mut items) => {
                let has_more = items.len() > page_size as usize;
                items.truncate(page_size as usize);
                let next_after = items
                    .last()
                    .filter(|_| has_more)
                    .map(|item| item.slug.clone());
                return Ok(Json(TriggerListResponse::Page(TriggerInventoryPage {
                    items,
                    after: query.after,
                    search: query.search,
                    page_size,
                    next_after,
                })));
            }
            Err(StorageError::Unsupported(_))
                if query.after.is_none() && query.search.is_none() => {}
            Err(error) => return Err(ApiError::from_storage(error, "trigger")),
        }
    } else if query.view.is_some()
        || query.after.is_some()
        || query.search.is_some()
        || query.page_size.is_some()
    {
        return Err(ApiError::InvalidArgument(
            "trigger page selectors require view=page".into(),
        ));
    }
    let triggers = state
        .storage
        .list_triggers(tenant_ref.as_ref(), query.limit)
        .await
        .map_err(|e| ApiError::from_storage(e, "trigger"))?;
    Ok(Json(TriggerListResponse::Legacy(
        triggers.into_iter().map(redact_trigger_config).collect(),
    )))
}

#[derive(Serialize, ToSchema)]
#[serde(untagged)]
pub(crate) enum TriggerListResponse {
    Legacy(Vec<TriggerDef>),
    Page(TriggerInventoryPage),
}

#[utoipa::path(get, path = "/triggers/{slug}", tag = "triggers",
    params(("slug" = String, Path, description = "Trigger slug")),
    responses(
        (status = 200, description = "Trigger. For activepieces_poll triggers the \
            response additionally carries a `poll_state` field (cursor, last_error, \
            consecutive_failures, last_poll_at).",
            body = orch8_types::trigger::TriggerDef),
        (status = 404, description = "Not found"),
    )
)]
pub(crate) async fn get_trigger(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(slug): Path<String>,
) -> Result<impl IntoResponse, ApiError> {
    let trigger = state
        .storage
        .get_trigger(
            tenant_ctx.as_ref().map(|axum::Extension(c)| &c.tenant_id),
            &slug,
        )
        .await
        .map_err(|e| ApiError::from_storage(e, "trigger"))?
        .ok_or_else(|| ApiError::NotFound(format!("trigger '{slug}'")))?;
    crate::auth::enforce_tenant_access(
        &tenant_ctx,
        &trigger.tenant_id,
        &format!("trigger '{slug}'"),
    )?;

    // Polling / cursor-based triggers surface their runtime bookkeeping
    // (cursor, last_error, consecutive_failures) alongside the definition.
    if matches!(
        trigger.trigger_type,
        TriggerType::ActivepiecesPoll | TriggerType::Kafka | TriggerType::PostgresRows
    ) {
        let poll_state = state
            .storage
            .get_trigger_poll_state(&slug)
            .await
            .map_err(|e| ApiError::from_storage(e, "trigger_poll_state"))?;
        let trigger = redact_trigger_config(trigger);
        let mut body = serde_json::to_value(&trigger)
            .map_err(|e| ApiError::Internal(format!("trigger serialization failed: {e}")))?;
        if let serde_json::Value::Object(map) = &mut body {
            let mut poll_state = poll_state.map_or(serde_json::Value::Null, |s| {
                serde_json::to_value(s).unwrap_or(serde_json::Value::Null)
            });
            if let serde_json::Value::Object(state) = &mut poll_state
                && let Some(serde_json::Value::String(error)) = state.get_mut("last_error")
            {
                *error = RedactionPolicy::default().safe_excerpt(error);
            }
            map.insert("poll_state".into(), poll_state);
        }
        return Ok(Json(body).into_response());
    }
    Ok(Json(redact_trigger_config(trigger)).into_response())
}

#[utoipa::path(delete, path = "/triggers/{slug}", tag = "triggers",
    params(("slug" = String, Path, description = "Trigger slug")),
    responses(
        (status = 204, description = "Deleted"),
        (status = 404, description = "Not found"),
    )
)]
pub(crate) async fn delete_trigger(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(slug): Path<String>,
) -> Result<impl IntoResponse, ApiError> {
    // Verify it exists first.
    let trigger = state
        .storage
        .get_trigger(
            tenant_ctx.as_ref().map(|axum::Extension(c)| &c.tenant_id),
            &slug,
        )
        .await
        .map_err(|e| ApiError::from_storage(e, "trigger"))?
        .ok_or_else(|| ApiError::NotFound(format!("trigger '{slug}'")))?;
    crate::auth::enforce_tenant_access(
        &tenant_ctx,
        &trigger.tenant_id,
        &format!("trigger '{slug}'"),
    )?;

    state
        .storage
        .delete_trigger(&slug)
        .await
        .map_err(|e| ApiError::from_storage(e, "trigger"))?;

    Ok(StatusCode::NO_CONTENT)
}

/// Fire a trigger: create a new instance from the trigger's sequence.
///
/// The request body becomes the initial `context.data` for the instance.
#[utoipa::path(post, path = "/triggers/{slug}/fire", tag = "triggers",
    params(("slug" = String, Path, description = "Trigger slug")),
    request_body = serde_json::Value,
    responses(
        (status = 201, description = "Instance created"),
        (status = 400, description = "Trigger disabled or bad secret"),
        (status = 404, description = "Not found"),
    )
)]
pub(crate) async fn fire_trigger(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(slug): Path<String>,
    headers: HeaderMap,
    Json(body): Json<serde_json::Value>,
) -> Result<impl IntoResponse, ApiError> {
    let trigger = state
        .storage
        .get_trigger(
            tenant_ctx.as_ref().map(|axum::Extension(c)| &c.tenant_id),
            &slug,
        )
        .await
        .map_err(|e| ApiError::from_storage(e, "trigger"))?
        .ok_or_else(|| ApiError::NotFound(format!("trigger '{slug}'")))?;
    crate::auth::enforce_tenant_access(
        &tenant_ctx,
        &trigger.tenant_id,
        &format!("trigger '{slug}'"),
    )?;

    if !trigger.enabled {
        return Err(ApiError::InvalidArgument(format!(
            "trigger '{slug}' is disabled"
        )));
    }

    // Validate trigger secret if configured. Empty configured secrets are
    // treated as unauthenticated (defence in depth — creation should reject them).
    if let Some(ref secret) = trigger.secret {
        if secret.is_empty() {
            tracing::warn!(slug = %slug, "trigger has an empty secret — rejecting fire request");
            return Err(ApiError::Unauthorized);
        }
        let provided = headers
            .get("x-trigger-secret")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if !orch8_types::auth::verify_secret_constant_time(provided, secret.expose()) {
            return Err(ApiError::Unauthorized);
        }
    }

    let meta = serde_json::json!({ "source": "http_fire" });
    let instance_id = orch8_engine::triggers::create_trigger_instance(
        &*state.storage,
        &trigger,
        body,
        meta,
        None,
    )
    .await?;

    Ok((
        StatusCode::CREATED,
        Json(serde_json::json!({
            "instance_id": instance_id,
            "trigger": slug,
            "sequence_name": trigger.sequence_name,
        })),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trigger_response_redacts_provider_credentials() {
        let now = chrono::Utc::now();
        let trigger = TriggerDef {
            slug: "events".into(),
            sequence_name: "process".into(),
            version: None,
            tenant_id: TenantId::unchecked("tenant-a"),
            namespace: "default".into(),
            enabled: true,
            secret: None,
            trigger_type: TriggerType::PubSub,
            config: serde_json::json!({
                "credentials_json": {"private_key": "secret-key"},
                "endpoint": "https://user:pass@example.com/pull?api_key=secret"
            }),
            created_at: now,
            updated_at: now,
        };

        let redacted = redact_trigger_config(trigger);
        assert_eq!(
            redacted.config["credentials_json"],
            orch8_types::redaction::REDACTED
        );
        let endpoint = redacted.config["endpoint"].as_str().unwrap();
        assert!(!endpoint.contains("user:pass"));
        assert!(!endpoint.contains("api_key=secret"));
    }
}
