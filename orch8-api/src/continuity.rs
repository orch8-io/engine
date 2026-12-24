//! Portable-continuity control-plane endpoints.

mod attention_queue;
pub(crate) use attention_queue::{
    __path_inspect_attention_task, __path_list_attention_tasks, inspect_attention_task,
    list_attention_tasks,
};
mod delegation;
mod effect_resolution;
pub(crate) mod effect_review;
pub(crate) mod federation_acceptance;
pub(crate) mod federation_signing;
use delegation::claim_delegation;
mod handoffs;
mod local_recovery;
pub(crate) mod residency;
#[allow(unused_imports)]
pub(crate) use handoffs::{
    __path_inspect_device_capsule_attachment, __path_list_handoffs,
    inspect_device_capsule_attachment, list_handoffs,
};
mod streams;
mod what_if;
#[allow(unused_imports)]
pub(crate) use what_if::extract_test_fixture_data;
use what_if::{
    evaluate_what_if_invariants, is_real_output_row, scenario_mocks, sequence_step_blocks,
};
mod live_migration;
#[allow(unused_imports)]
pub(crate) use live_migration::{__path_list_live_migrations, list_live_migrations};
mod compensation;
#[allow(unused_imports)]
pub(crate) use compensation::{
    __path_create_compensation_run, __path_get_active_compensation_run, CreateCompensationRequest,
    create_compensation_run, get_active_compensation_run,
};
mod optimization;
mod scenarios;
#[allow(unused_imports)]
pub(crate) use optimization::{__path_inspect_federation, inspect_federation};
use optimization::{RESIDENCY_OPERATIONS, inspect_federation_input, residency_report};
#[allow(unused_imports)]
pub(crate) use optimization::{VerifyFederationRequest, verify_federation};

use std::fmt::Write as _;
use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use chrono::{Duration, SubsecRound, Utc};
use orch8_publisher::capsule::{SignedCapsuleManifest, sign_capsule_manifest};
use orch8_publisher::grant::{
    SignedContinuationGrant, sign_continuation_grant, verify_signed_continuation_grant,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use zeroize::{Zeroize, Zeroizing};

use orch8_engine::continuity::{CompatibilityFinding, assess_compatibility};
use orch8_types::continuity::{
    CapsuleId, CapsuleRequirements, ContinuationGrant, ContinuationGrantId, ContinuationGrantState,
    ContinuityExecution, ContinuityId, ContinuityStream, DataClassification, EffectId,
    EffectReceipt, EffectState, ExecutionEpoch, ExecutionHandoff, GrantAction, HandoffId,
    HandoffState, HandoffSummary, LocalityPolicy, OwnershipState, PlacementDecision,
    PlacementDecisionId, PlacementEvidence, PolicyOutcome, RuntimeCapabilities, RuntimeId,
    RuntimeTrustLevel, StreamFrame, StreamFrameState, StreamId,
};
use orch8_types::continuity_advanced::{
    AttentionState, AttentionTask, AttentionTaskId, BudgetReservation, BudgetReservationId,
    CheckpointBoundary, CompensationExecutionStep, CompensationPlan, CompensationRunId,
    CompensationRunRecord, CompensationRunState, CompensationStepState, DeviceDelegation,
    DurableWritePhase, EvaluationId, EvaluationOutcome, EvaluationScope, EvaluationScore,
    ExtractedEffectMock, ExtractedTestFixture, FaultInjection, FaultKind, FaultLabRun,
    FaultProfile, FederationEnvelope, FederationPeerId, ForkEffectMode, GeneratedScenario,
    InvariantId, InvariantResult, InvariantResultId, InvariantRule, LiveMigrationPlan,
    LiveMigrationRecord, LiveMigrationState, LiveMigrationSummary, MigrationDisposition,
    MigrationPlanId, OptimizationRecommendation, OwnershipTransition, ProviderCandidate,
    RecommendationId, ReservationState, ResidencyEvidence, ReviewerCapabilities,
    ScenarioGenerationSpec, ScenarioId, StateTransform, WhatIfRunRecord, WhatIfScenario,
    WorkflowInvariant,
};
use orch8_types::ids::{InstanceId, SequenceId, TenantId};
use orch8_types::release::{InFlightPolicy, ReleaseDecision, ReleaseState, WorkflowRelease};
use orch8_types::sequence::SequenceStatus;

use crate::AppState;
use crate::error::ApiError;

pub(crate) mod product_api;

#[allow(clippy::too_many_lines)] // one declarative map of the continuity HTTP surface
pub fn routes() -> Router<AppState> {
    Router::new()
        .merge(product_api::routes())
        .route("/continuity/executions", post(create_execution))
        .route("/continuity/executions/{id}", get(get_execution))
        .route("/continuity/executions/{id}/locations", get(list_locations))
        .route(
            "/continuity/executions/{id}/handoffs",
            get(handoffs::list_handoffs),
        )
        .route(
            "/continuity/executions/{id}/handoff-preview",
            post(handoffs::handoff_preview),
        )
        .route("/continuity/handoffs", post(handoffs::create_handoff))
        .route("/continuity/handoffs/{id}", get(handoffs::get_handoff))
        .route(
            "/continuity/handoffs/{id}/export",
            post(handoffs::export_handoff),
        )
        .route(
            "/continuity/handoffs/{id}/attach-device-capsule",
            get(handoffs::inspect_device_capsule_attachment).post(handoffs::attach_device_capsule),
        )
        .route(
            "/continuity/handoffs/{id}/accept",
            post(handoffs::accept_handoff),
        )
        .route(
            "/continuity/handoffs/{id}/accept-external",
            post(handoffs::accept_external_handoff),
        )
        .route(
            "/continuity/handoffs/{id}/reject",
            post(handoffs::reject_handoff),
        )
        .route(
            "/continuity/handoffs/{id}/resume",
            post(handoffs::resume_handoff),
        )
        .route(
            "/continuity/handoffs/{id}/resume-external",
            post(handoffs::resume_external_handoff),
        )
        .route(
            "/continuity/handoffs/{id}/revoke",
            post(handoffs::revoke_handoff),
        )
        .route(
            "/continuity/capsules/import",
            post(handoffs::import_capsule),
        )
        .route("/continuity/grants", post(issue_continuation_grant))
        .route(
            "/continuity/grants/consume",
            post(consume_continuation_grant),
        )
        .route("/continuity/executions/{id}/effects", get(list_effects))
        .route(
            "/continuity/executions/{id}/effects/{effect_id}",
            get(get_execution_effect),
        )
        .route("/instances/{id}/effects", get(list_instance_effects))
        .route(
            "/continuity/effects/review",
            get(effect_review::list_review),
        )
        .route(
            "/continuity/effects/{id}/resolve",
            post(effect_resolution::resolve),
        )
        .route(
            "/continuity/executions/{id}/provenance",
            get(list_provenance).post(record_provenance_boundary),
        )
        .route(
            "/continuity/executions/{id}/provenance/verify",
            get(verify_provenance),
        )
        .route(
            "/continuity/executions/{id}/provenance/entries/{entry_id}",
            get(get_provenance_entry),
        )
        .route(
            "/continuity/executions/{id}/provenance/boundary",
            get(review_exact_provenance_boundary).post(append_exact_provenance_boundary),
        )
        .route("/runtimes/register", post(register_runtime))
        .route("/runtimes", get(list_runtimes))
        .route(
            "/continuity/executions/{id}/placement",
            post(choose_placement),
        )
        .route("/continuity/streams", post(streams::create_stream))
        .route(
            "/continuity/streams/{id}/frames",
            get(streams::list_stream_frames).post(streams::append_stream_frame),
        )
        .route(
            "/continuity/streams/{id}/windows",
            get(streams::list_stream_windows),
        )
        .route(
            "/continuity/streams/{id}/retract",
            post(streams::retract_stream_frames),
        )
        .route(
            "/continuity/invariants",
            get(list_invariants).post(create_invariant),
        )
        .route("/continuity/invariants/{rule_id}", get(get_invariant_rule))
        .route(
            "/continuity/executions/{id}/invariants/evaluate",
            post(evaluate_invariants),
        )
        .route(
            "/continuity/executions/{id}/invariants/results",
            get(list_invariant_results),
        )
        .route(
            "/continuity/executions/{id}/invariants/results/{result_id}",
            get(get_invariant_result),
        )
        .route(
            "/continuity/executions/{id}/evaluations",
            get(list_evaluations).post(append_evaluation),
        )
        .route(
            "/continuity/executions/{id}/budget-reservations",
            get(list_execution_budget_reservations).post(reserve_execution_budget),
        )
        .route(
            "/continuity/executions/{id}/budget-reservations/{reservation_id}/reconcile",
            post(reconcile_execution_budget),
        )
        .route(
            "/continuity/executions/{id}/budget-reservations/{reservation_id}/release",
            post(release_execution_budget),
        )
        .route(
            "/continuity/attention",
            get(list_attention_tasks).post(create_attention_task),
        )
        .route("/continuity/attention/{id}", get(inspect_attention_task))
        .route(
            "/continuity/attention/{id}/assign",
            post(assign_attention_task),
        )
        .route(
            "/continuity/attention/{id}/decide",
            post(decide_attention_task),
        )
        .route(
            "/continuity/executions/{id}/checkpoints",
            get(list_continuity_checkpoints),
        )
        .route(
            "/continuity/executions/{id}/checkpoints/{checkpoint_id}",
            get(get_continuity_checkpoint),
        )
        .route(
            "/continuity/executions/{id}/what-if",
            get(what_if::list_what_if_runs).post(what_if::run_what_if),
        )
        .route(
            "/continuity/executions/{id}/test-fixture",
            post(what_if::extract_test_fixture),
        )
        .route(
            "/continuity/executions/{id}/migrations",
            get(live_migration::list_live_migrations),
        )
        .route(
            "/continuity/migrations/plan",
            post(live_migration::plan_live_migration),
        )
        .route(
            "/continuity/migrations/{id}",
            get(live_migration::get_live_migration),
        )
        .route(
            "/continuity/migrations/{id}/apply",
            post(live_migration::apply_live_migration),
        )
        .route(
            "/continuity/migrations/{id}/rollback",
            post(live_migration::rollback_live_migration),
        )
        .route(
            "/continuity/executions/{id}/compensations/preview",
            post(compensation::preview_compensation),
        )
        .route(
            "/continuity/executions/{id}/compensations",
            post(compensation::create_compensation_run),
        )
        .route(
            "/continuity/executions/{id}/compensations/active",
            get(compensation::get_active_compensation_run),
        )
        .route(
            "/continuity/compensations/{id}",
            get(compensation::get_compensation_run),
        )
        .route(
            "/continuity/compensations/{id}/claim",
            post(compensation::claim_compensation_step),
        )
        .route(
            "/continuity/compensations/{id}/steps/{effect_id}/complete",
            post(compensation::complete_compensation_step),
        )
        .route(
            "/continuity/compensations/{id}/steps/{effect_id}/fail",
            post(compensation::fail_compensation_step),
        )
        .route(
            "/continuity/compensations/{id}/steps/{effect_id}/verify",
            post(compensation::verify_compensation_step),
        )
        .route(
            "/continuity/scenarios/generate",
            post(scenarios::generate_scenarios),
        )
        .route(
            "/continuity/scenarios/reproduce",
            post(scenarios::reproduce_incident),
        )
        .route("/continuity/fault-lab/run", post(scenarios::run_fault_lab))
        .route(
            "/continuity/providers/choose",
            post(optimization::choose_provider),
        )
        .route(
            "/continuity/optimizations/recommend",
            post(optimization::recommend_optimizations),
        )
        .route(
            "/continuity/optimizations/{id}/accept",
            post(optimization::accept_optimization),
        )
        .route(
            "/continuity/evaluations/gate",
            post(optimization::evaluate_gate),
        )
        .route(
            "/continuity/evaluations/stored-gate",
            post(optimization::evaluate_stored_gate),
        )
        .route(
            "/continuity/residency/evaluate",
            post(optimization::evaluate_residency),
        )
        .route(
            "/continuity/executions/{id}/residency-evaluations",
            get(residency::list),
        )
        .route(
            "/continuity/executions/{id}/residency-evaluations/{evaluation_id}",
            get(residency::read).put(residency::record),
        )
        .route(
            "/continuity/disclosure/minimize",
            post(optimization::minimize_disclosure),
        )
        .route(
            "/continuity/federation/inspect",
            post(optimization::inspect_federation),
        )
        .route(
            "/continuity/federation/acceptances",
            post(federation_acceptance::accept),
        )
        .route(
            "/continuity/federation/acceptances/{id}",
            get(federation_acceptance::read),
        )
        .route(
            "/continuity/federation/verify",
            post(optimization::verify_federation),
        )
        .route(
            "/continuity/executions/{id}/federation-signatures/{request_id}",
            get(federation_signing::read).put(federation_signing::sign),
        )
        .route(
            "/continuity/federation/sign",
            post(optimization::sign_federation),
        )
        .route("/continuity/delegations/claim", post(claim_delegation))
        .route("/continuity/delegations/{id}", get(get_delegation))
}

// Adapt optional capability lookup with the same operation context used by
// its asynchronous storage error. This keeps authorization and validation
// ahead of capability access without wrapping each operation in a future.
impl AppState {
    fn continuity_store(
        &self,
        context: &str,
    ) -> Result<&dyn orch8_storage::ContinuityStore, ApiError> {
        self.storage
            .continuity()
            .map_err(|error| ApiError::from_storage(error, context))
    }

    fn resource_store(&self, context: &str) -> Result<&dyn orch8_storage::ResourceStore, ApiError> {
        self.storage
            .resources()
            .map_err(|error| ApiError::from_storage(error, context))
    }
}

#[derive(Debug, Deserialize)]
pub(crate) struct TenantQuery {
    tenant_id: String,
}

fn query_tenant(
    tenant_ctx: &crate::auth::OptionalTenant,
    value: &str,
) -> Result<TenantId, ApiError> {
    let requested = TenantId::new(value).map_err(ApiError::InvalidArgument)?;
    crate::auth::enforce_tenant_create(tenant_ctx, &requested)
}

pub(crate) fn hex_sha256(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut encoded = String::with_capacity(64);
    for byte in digest {
        write!(&mut encoded, "{byte:02x}").expect("writing to a String cannot fail");
    }
    encoded
}

/// Append a payload-free, signed provenance boundary. Concurrent writers race
/// on the predecessor uniqueness constraint and retry from the new head, so a
/// successful append cannot fork the retained chain.
async fn append_provenance_boundary<T: Serialize + ?Sized>(
    state: &AppState,
    execution: &ContinuityExecution,
    kind: &str,
    summary: &str,
    evidence: &T,
) -> Result<(), ApiError> {
    let encoded = serde_json::to_vec(evidence)
        .map_err(|error| ApiError::Internal(format!("serialize provenance evidence: {error}")))?;
    let payload_sha256 = hex_sha256(&encoded);
    append_provenance_digest(state, execution, kind, summary, &payload_sha256).await
}

pub(crate) async fn append_provenance_digest(
    state: &AppState,
    execution: &ContinuityExecution,
    kind: &str,
    summary: &str,
    payload_sha256: &str,
) -> Result<(), ApiError> {
    orch8_engine::provenance::append_provenance_digest(
        state.storage.as_ref(),
        state.provenance_signer(),
        execution,
        kind,
        summary,
        payload_sha256,
    )
    .await
    .map_err(|error| ApiError::from_storage(error, "provenance append"))
}

#[derive(Debug, Deserialize)]
struct IssueGrantRequest {
    tenant_id: TenantId,
    continuity_id: ContinuityId,
    destination_runtime_id: RuntimeId,
    #[serde(default)]
    subject: Option<String>,
    allowed_actions: Vec<GrantAction>,
    ttl_seconds: u32,
}

#[derive(Debug, Serialize)]
struct IssueGrantResponse {
    signed_grant: SignedContinuationGrant,
    token: String,
}

async fn issue_continuation_grant(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    binding: crate::browser_sessions::OptionalBinding,
    Json(body): Json<IssueGrantRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    let device = crate::browser_sessions::device_binding(&binding);
    // A device session only grants a destination the right to accept a
    // delegation of an execution its own runtime owns (checked below).
    if device.is_some() && body.allowed_actions != [GrantAction::Accept] {
        return Err(ApiError::Forbidden(
            "device sessions may only issue accept grants".into(),
        ));
    }
    if !(1..=86_400).contains(&body.ttl_seconds) {
        return Err(ApiError::InvalidArgument(
            "grant ttl_seconds must be between 1 and 86400".into(),
        ));
    }
    if body.allowed_actions.is_empty() || body.allowed_actions.len() > 3 {
        return Err(ApiError::InvalidArgument(
            "a grant requires between one and three actions".into(),
        ));
    }
    let mut unique_actions = body.allowed_actions.clone();
    unique_actions.sort_by_key(|action| *action as u8);
    unique_actions.dedup();
    if unique_actions.len() != body.allowed_actions.len() {
        return Err(ApiError::InvalidArgument(
            "grant actions must not contain duplicates".into(),
        ));
    }
    if body.subject.as_ref().is_some_and(|value| value.len() > 128) {
        return Err(ApiError::InvalidArgument(
            "grant subject must not exceed 128 bytes".into(),
        ));
    }
    let crypto = state.continuity_crypto.as_ref().ok_or_else(|| {
        ApiError::Unavailable(
            "continuation grants are disabled without a configured engine encryption key".into(),
        )
    })?;
    let execution = state
        .continuity_store("continuity execution")?
        .get_continuity_execution(&tenant_id, body.continuity_id)
        .await
        .map_err(|error| ApiError::from_storage(error, "continuity execution"))?
        .ok_or_else(|| ApiError::NotFound("continuity execution".into()))?;
    if let Some(device) = device
        && execution.owner_runtime_id != device.runtime_id
    {
        return Err(ApiError::NotFound("continuity execution".into()));
    }
    let now = Utc::now();
    let destination_is_known = state
        .continuity_store("runtime capabilities")?
        .get_runtime_capability(&tenant_id, body.destination_runtime_id, now)
        .await
        .map_err(|error| ApiError::from_storage(error, "runtime capabilities"))?
        .is_some();
    if !destination_is_known {
        return Err(ApiError::Conflict(
            "grant destination must have a live capability registration".into(),
        ));
    }
    let token_bytes: [u8; 32] = rand::random();
    let token = BASE64.encode(token_bytes);
    let grant = ContinuationGrant {
        id: ContinuationGrantId::new(),
        tenant_id,
        continuity_id: body.continuity_id,
        expected_epoch: execution.epoch,
        destination_runtime_id: body.destination_runtime_id,
        subject: body.subject,
        allowed_actions: body.allowed_actions,
        nonce_sha256: hex_sha256(&token_bytes),
        state: ContinuationGrantState::Active,
        issued_at: now,
        expires_at: now + Duration::seconds(i64::from(body.ttl_seconds)),
        consumed_at: None,
        signing_key_id: crypto.signing_key_id.clone(),
    };
    let signed_grant = sign_continuation_grant(grant.clone(), &crypto.signing_key)
        .map_err(|error| ApiError::Internal(error.to_string()))?;
    state
        .continuity_store("continuation grant")?
        .create_continuation_grant(&grant)
        .await
        .map_err(|error| ApiError::from_storage(error, "continuation grant"))?;
    Ok((
        StatusCode::CREATED,
        Json(IssueGrantResponse {
            signed_grant,
            token,
        }),
    ))
}

#[derive(Debug, Deserialize)]
struct ConsumeGrantRequest {
    tenant_id: TenantId,
    action: GrantAction,
    token: String,
    signed_grant: SignedContinuationGrant,
}

async fn consume_continuation_grant(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Json(body): Json<ConsumeGrantRequest>,
) -> Result<Json<ContinuationGrant>, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    let crypto = state.continuity_crypto.as_ref().ok_or_else(|| {
        ApiError::Unavailable(
            "continuation grants are disabled without a configured engine encryption key".into(),
        )
    })?;
    let trusted_key = BASE64.encode(crypto.signing_key.verifying_key().to_bytes());
    verify_signed_continuation_grant(&body.signed_grant, &[trusted_key])
        .map_err(|error| ApiError::Conflict(error.to_string()))?;
    let grant = &body.signed_grant.grant;
    grant
        .validate_claim(
            Utc::now(),
            &tenant_id,
            grant.continuity_id,
            grant.expected_epoch,
            grant.destination_runtime_id,
            body.action,
        )
        .map_err(|error| ApiError::Conflict(error.to_string()))?;
    let token = BASE64
        .decode(&body.token)
        .map_err(|_| ApiError::InvalidArgument("grant token is not valid base64".into()))?;
    if token.len() != 32 {
        return Err(ApiError::InvalidArgument(
            "grant token must decode to 32 bytes".into(),
        ));
    }
    let now = Utc::now();
    let consumed = async {
        state
            .storage
            .continuity()?
            .consume_continuation_grant(&tenant_id, grant.id, &hex_sha256(&token), now)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "continuation grant"))?;
    if !consumed {
        return Err(ApiError::Conflict(
            "continuation grant is expired, revoked, invalid, or already consumed".into(),
        ));
    }
    let mut result = grant.clone();
    result.state = ContinuationGrantState::Consumed;
    result.consumed_at = Some(now);
    Ok(Json(result))
}

#[derive(Debug, Deserialize)]
#[allow(clippy::struct_field_names)] // wire names are explicit domain identifiers
struct CreateExecutionRequest {
    tenant_id: TenantId,
    instance_id: InstanceId,
    runtime_id: RuntimeId,
    /// The instance is hosted by `runtime_id` (a phone's local engine, a
    /// desktop node) rather than by this server: register its continuity
    /// identity so the runtime can delegate and hand off through the control
    /// plane. The instance must not exist on the server and the runtime must
    /// hold a live registration. Idempotent for the same owner.
    #[serde(default)]
    hosted_by_runtime: bool,
}

async fn create_execution(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    binding: crate::browser_sessions::OptionalBinding,
    Json(body): Json<CreateExecutionRequest>,
) -> Result<axum::response::Response, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    // A device session registers only executions its own runtime hosts; it
    // can never attach a continuity identity to a server-hosted instance.
    if crate::browser_sessions::device_binding(&binding).is_some() {
        if !body.hosted_by_runtime {
            return Err(ApiError::Forbidden(
                "device sessions may only register runtime-hosted executions".into(),
            ));
        }
        crate::device_sessions::enforce_bound_runtime(&binding, body.runtime_id)?;
    }
    let instance = state
        .storage
        .get_instance(body.instance_id)
        .await
        .map_err(|error| ApiError::from_storage(error, "instance"))?;
    if body.hosted_by_runtime {
        if instance.is_some() {
            return Err(ApiError::Conflict(
                "a runtime-hosted execution cannot name an instance hosted by this server".into(),
            ));
        }
        let registered = state
            .continuity_store("runtime capabilities")?
            .get_runtime_capability(&tenant_id, body.runtime_id, Utc::now())
            .await
            .map_err(|error| ApiError::from_storage(error, "runtime capabilities"))?
            .is_some();
        if !registered {
            return Err(ApiError::Conflict(
                "the hosting runtime must have a live capability registration".into(),
            ));
        }
    } else {
        let instance =
            instance.ok_or_else(|| ApiError::NotFound(format!("instance {}", body.instance_id)))?;
        crate::auth::enforce_tenant_access(&tenant_ctx, &instance.tenant_id, "instance")?;
        if instance.tenant_id != tenant_id {
            return Err(ApiError::NotFound("instance".into()));
        }
    }
    if let Some(existing) = state
        .continuity_store("continuity execution")?
        .get_continuity_execution_by_instance(&tenant_id, body.instance_id)
        .await
        .map_err(|error| ApiError::from_storage(error, "continuity execution"))?
    {
        // A runtime re-registering its own hosted execution (the first
        // response was lost to a disconnect) gets the same identity back.
        if body.hosted_by_runtime
            && existing.owner_runtime_id == body.runtime_id
            && existing.current_instance_id == body.instance_id
        {
            return Ok((StatusCode::OK, Json(existing)).into_response());
        }
        return Err(ApiError::Conflict(format!(
            "instance already belongs to continuity execution {}",
            existing.continuity_id
        )));
    }
    let execution = ContinuityExecution {
        continuity_id: ContinuityId::new(),
        tenant_id,
        current_instance_id: body.instance_id,
        owner_runtime_id: body.runtime_id,
        epoch: ExecutionEpoch::initial(),
        state: OwnershipState::Owned,
        updated_at: Utc::now(),
    };
    state
        .continuity_store("continuity execution")?
        .create_continuity_execution(&execution)
        .await
        .map_err(|error| ApiError::from_storage(error, "continuity execution"))?;
    append_provenance_boundary(
        &state,
        &execution,
        if body.hosted_by_runtime {
            "execution_registered_by_runtime"
        } else {
            "execution_created"
        },
        if body.hosted_by_runtime {
            "runtime-hosted continuity execution registered"
        } else {
            "continuity execution created"
        },
        &execution,
    )
    .await?;
    Ok((StatusCode::CREATED, Json(execution)).into_response())
}

async fn get_execution(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<ContinuityId>,
    Query(query): Query<TenantQuery>,
) -> Result<Json<ContinuityExecution>, ApiError> {
    let tenant_id = query_tenant(&tenant_ctx, &query.tenant_id)?;
    let execution = async {
        state
            .storage
            .continuity()?
            .get_continuity_execution(&tenant_id, id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "continuity execution"))?
    .ok_or_else(|| ApiError::NotFound(format!("continuity execution {id}")))?;
    Ok(Json(execution))
}

async fn list_locations(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<ContinuityId>,
    Query(query): Query<TenantQuery>,
) -> Result<Json<Vec<orch8_types::continuity::ContinuityLocation>>, ApiError> {
    let tenant_id = query_tenant(&tenant_ctx, &query.tenant_id)?;
    let locations = async {
        state
            .storage
            .continuity()?
            .list_continuity_locations(&tenant_id, id, 10_000)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "continuity locations"))?;
    if locations.is_empty() {
        let exists = async {
            state
                .storage
                .continuity()?
                .get_continuity_execution(&tenant_id, id)
                .await
        }
        .await
        .map_err(|error| ApiError::from_storage(error, "continuity execution"))?
        .is_some();
        if !exists {
            return Err(ApiError::NotFound(format!("continuity execution {id}")));
        }
    }
    Ok(Json(locations))
}

#[derive(Debug, Deserialize)]
struct RuntimeRegistrationRequest {
    tenant_id: TenantId,
    capabilities: RuntimeCapabilities,
}

const MAX_RUNTIME_FACTS_PER_KIND: usize = 256;
const MAX_RUNTIME_FACT_LENGTH: usize = 256;

fn validate_runtime_facts(capabilities: &RuntimeCapabilities) -> Result<(), ApiError> {
    if let Some(protocol) = capabilities.delegation_protocol {
        protocol.validate().map_err(|_| {
            ApiError::InvalidArgument("invalid delegation protocol capability contract".into())
        })?;
    }
    let fact_groups = [
        capabilities.handlers.as_slice(),
        capabilities.plugins.as_slice(),
        capabilities.credentials.as_slice(),
        capabilities.regions.as_slice(),
        capabilities.hardware.as_slice(),
    ];
    if fact_groups
        .iter()
        .any(|facts| facts.len() > MAX_RUNTIME_FACTS_PER_KIND)
    {
        return Err(ApiError::InvalidArgument(format!(
            "runtime capability lists may contain at most {MAX_RUNTIME_FACTS_PER_KIND} facts"
        )));
    }
    if fact_groups.iter().any(|facts| {
        facts
            .iter()
            .any(|fact| fact.trim().is_empty() || fact.len() > MAX_RUNTIME_FACT_LENGTH)
    }) {
        return Err(ApiError::InvalidArgument(format!(
            "runtime capability facts must be non-empty and at most {MAX_RUNTIME_FACT_LENGTH} bytes"
        )));
    }
    orch8_types::placement::validate_runtime_labels(&capabilities.labels)
        .map_err(ApiError::InvalidArgument)?;
    Ok(())
}

pub(crate) fn validate_runtime_registration(
    capabilities: &RuntimeCapabilities,
    now: chrono::DateTime<Utc>,
) -> Result<(), ApiError> {
    validate_runtime_facts(capabilities)?;
    if capabilities.expires_at <= now {
        return Err(ApiError::InvalidArgument(
            "runtime capability expiry must be in the future".into(),
        ));
    }
    if capabilities.observed_at > now + Duration::seconds(30) {
        return Err(ApiError::InvalidArgument(
            "runtime capability observation is too far in the future".into(),
        ));
    }
    if capabilities.expires_at <= capabilities.observed_at
        || capabilities.expires_at - capabilities.observed_at > Duration::minutes(5)
    {
        return Err(ApiError::InvalidArgument(
            "runtime capability lifetime must be positive and no longer than five minutes".into(),
        ));
    }
    if capabilities
        .battery_percent
        .is_some_and(|percentage| percentage > 100)
    {
        return Err(ApiError::InvalidArgument(
            "runtime battery_percent must be at most 100".into(),
        ));
    }
    if capabilities.trust > RuntimeTrustLevel::Registered {
        return Err(ApiError::InvalidArgument(
            "signed or attested runtime trust requires a verified attestation flow".into(),
        ));
    }
    if let Some(public_key) = &capabilities.capsule_signing_public_key {
        let bytes: [u8; 32] = BASE64
            .decode(public_key)
            .map_err(|_| {
                ApiError::InvalidArgument("capsule signing public key is not valid base64".into())
            })?
            .try_into()
            .map_err(|_| {
                ApiError::InvalidArgument(
                    "capsule signing public key must decode to 32 bytes".into(),
                )
            })?;
        ed25519_dalek::VerifyingKey::from_bytes(&bytes).map_err(|_| {
            ApiError::InvalidArgument("capsule signing public key is invalid".into())
        })?;
    }
    Ok(())
}

async fn register_runtime(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Json(body): Json<RuntimeRegistrationRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    let now = Utc::now();
    validate_runtime_registration(&body.capabilities, now)?;
    async {
        state
            .storage
            .continuity()?
            .upsert_runtime_capabilities(&tenant_id, &body.capabilities)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "runtime capabilities"))?;
    Ok((StatusCode::CREATED, Json(body.capabilities)))
}

#[derive(Debug, Deserialize)]
pub(crate) struct ListRuntimesQuery {
    tenant_id: String,
    runtime_id: Option<RuntimeId>,
}

/// List live runtime advertisements for the tenant.
///
/// Device sessions can use the unfiltered list to discover eligible delegation
/// destinations. Those records include only runtime ID, kind, handlers, observation
/// time and expiry, with trust reported as registered. Exact UUID selection is
/// available to ordinary authorized tenant reads.
#[utoipa::path(get, path = "/runtimes", tag = "continuity",
    params(("tenant_id" = String, Query, description = "Tenant that owns the runtime registrations"),
           ("runtime_id" = Option<Uuid>, Query, description = "Read one live runtime by UUID, independent of the list limit")),
    responses(
        (status = 200, description = "Live runtime advertisements. Device sessions receive only reduced delegation destinations from the unfiltered list.",
         body = Vec<RuntimeCapabilities>,
         headers(("x-orch8-runtime-id" = String, description = "Confirmed exact runtime UUID, even when the result is empty"))),
        (status = 403, description = "Tenant authorization or exact-read access is denied")
    )
)]
pub(crate) async fn list_runtimes(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    binding: crate::browser_sessions::OptionalBinding,
    Query(query): Query<ListRuntimesQuery>,
) -> Result<impl IntoResponse, ApiError> {
    let tenant_id = query_tenant(&tenant_ctx, &query.tenant_id)?;
    let now = Utc::now();
    if let Some(id) = query.runtime_id {
        if crate::browser_sessions::device_binding(&binding).is_some() {
            return Err(ApiError::Forbidden(
                "Device sessions can list eligible delegation destinations".into(),
            ));
        }
        let exact = async {
            state
                .storage
                .continuity()?
                .get_runtime_capability(&tenant_id, id, now)
                .await
        }
        .await
        .map_err(|error| ApiError::from_storage(error, "runtime capabilities"))?;
        let id_header = HeaderValue::from_str(&id.into_uuid().to_string())
            .expect("a runtime UUID is a valid header");
        return Ok((
            [
                (
                    axum::http::header::CACHE_CONTROL,
                    HeaderValue::from_static("no-store"),
                ),
                (
                    axum::http::HeaderName::from_static("x-orch8-runtime-id"),
                    id_header,
                ),
            ],
            Json(exact.into_iter().collect::<Vec<_>>()),
        )
            .into_response());
    }
    let runtimes = async {
        state
            .storage
            .continuity()?
            .list_runtime_capabilities(&tenant_id, now, 1_000)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "runtime capabilities"))?;
    // A device session gets only live delegation destinations, reduced to
    // the facts it matches on — never the tenant's runtime inventory.
    if let Some(binding) = crate::browser_sessions::device_binding(&binding) {
        return Ok(Json(crate::device_sessions::destination_view(
            runtimes,
            binding.runtime_id,
            now,
        ))
        .into_response());
    }
    Ok(Json(runtimes).into_response())
}

async fn list_effects(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<ContinuityId>,
    Query(query): Query<TenantQuery>,
) -> Result<Json<Vec<EffectReceipt>>, ApiError> {
    let tenant_id = query_tenant(&tenant_ctx, &query.tenant_id)?;
    let receipts = async {
        state
            .storage
            .continuity()?
            .list_effect_receipts(&tenant_id, id, 10_000)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "effect receipts"))?;
    Ok(Json(receipts))
}

#[derive(Debug, serde::Serialize, utoipa::ToSchema)]
pub(crate) struct ExecutionEffectLookup {
    tenant_id: TenantId,
    continuity_id: ContinuityId,
    effect_id: EffectId,
    effect: Option<EffectReceipt>,
}

#[utoipa::path(
    get,
    path = "/continuity/executions/{id}/effects/{effect_id}",
    tag = "continuity",
    params(
        ("id" = ContinuityId, Path, description = "Continuity execution ID"),
        ("effect_id" = EffectId, Path, description = "Stored effect receipt ID"),
        ("tenant_id" = String, Query, description = "Execution tenant"),
    ),
    responses(
        (status = 200, description = "Exact scoped effect lookup", body = ExecutionEffectLookup),
    )
)]
pub(crate) async fn get_execution_effect(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path((id, effect_id)): Path<(ContinuityId, EffectId)>,
    Query(query): Query<TenantQuery>,
) -> Result<Json<ExecutionEffectLookup>, ApiError> {
    let tenant_id = query_tenant(&tenant_ctx, &query.tenant_id)?;
    let effect = async {
        state
            .storage
            .continuity()?
            .get_effect_receipt(&tenant_id, effect_id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "effect receipt"))?
    .filter(|row| row.tenant_id == tenant_id && row.continuity_id == id && row.id == effect_id);
    Ok(Json(ExecutionEffectLookup {
        tenant_id,
        continuity_id: id,
        effect_id,
        effect,
    }))
}

async fn list_instance_effects(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<InstanceId>,
    Query(query): Query<TenantQuery>,
) -> Result<Json<Vec<EffectReceipt>>, ApiError> {
    let tenant_id = query_tenant(&tenant_ctx, &query.tenant_id)?;
    let instance = state
        .storage
        .get_instance(id)
        .await
        .map_err(|error| ApiError::from_storage(error, "instance"))?
        .ok_or_else(|| ApiError::NotFound(format!("instance {id}")))?;
    crate::auth::enforce_tenant_access(&tenant_ctx, &instance.tenant_id, "instance")?;
    if instance.tenant_id != tenant_id {
        return Err(ApiError::NotFound("instance".into()));
    }
    let receipts = async {
        state
            .storage
            .continuity()?
            .list_instance_effect_receipts(&tenant_id, id, 10_000)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "effect receipts"))?;
    Ok(Json(receipts))
}

async fn list_provenance(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<ContinuityId>,
    Query(query): Query<TenantQuery>,
) -> Result<Json<Vec<orch8_types::continuity::ProvenanceEntry>>, ApiError> {
    let tenant_id = query_tenant(&tenant_ctx, &query.tenant_id)?;
    let entries = async {
        state
            .storage
            .continuity()?
            .list_provenance(&tenant_id, id, 10_000)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "provenance"))?;
    Ok(Json(entries))
}

#[derive(Debug, Serialize, utoipa::ToSchema)]
pub(crate) struct ProvenanceEntryLookup {
    tenant_id: TenantId,
    continuity_id: ContinuityId,
    entry_id: uuid::Uuid,
    entry: Option<orch8_types::continuity::ProvenanceEntry>,
}

#[utoipa::path(
    get, path = "/continuity/executions/{id}/provenance/entries/{entry_id}", tag = "continuity",
    params(
        ("id" = ContinuityId, Path, description = "Continuity execution ID"),
        ("entry_id" = uuid::Uuid, Path, description = "Stored provenance entry ID"),
        ("tenant_id" = String, Query, description = "Execution tenant"),
    ),
    responses((status = 200, description = "Scoped stored entry lookup without chain verification", body = ProvenanceEntryLookup))
)]
pub(crate) async fn get_provenance_entry(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path((id, entry_id)): Path<(ContinuityId, uuid::Uuid)>,
    Query(query): Query<TenantQuery>,
) -> Result<Json<ProvenanceEntryLookup>, ApiError> {
    let tenant_id = query_tenant(&tenant_ctx, &query.tenant_id)?;
    let entry = async {
        state
            .storage
            .continuity()?
            .get_provenance_entry(&tenant_id, id, entry_id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "provenance entry"))?;
    if entry.as_ref().is_some_and(|entry| {
        entry.tenant_id != tenant_id || entry.continuity_id != id || entry.id != entry_id
    }) {
        return Err(ApiError::Internal(
            "stored provenance entry scope differs".into(),
        ));
    }
    Ok(Json(ProvenanceEntryLookup {
        tenant_id,
        continuity_id: id,
        entry_id,
        entry,
    }))
}

#[derive(Debug, Deserialize)]
struct RecordProvenanceRequest {
    tenant_id: TenantId,
    kind: String,
    payload_sha256: String,
}

#[derive(Debug, Serialize, Deserialize, PartialEq, utoipa::ToSchema)]
pub(crate) struct ExactProvenanceBaseline {
    ownership: ContinuityExecution,
    current_head: Option<orch8_types::continuity::ProvenanceEntry>,
}

async fn exact_provenance_baseline(
    state: &AppState,
    tenant: &TenantId,
    id: ContinuityId,
) -> Result<ExactProvenanceBaseline, ApiError> {
    let ownership = async {
        state
            .storage
            .continuity()?
            .get_continuity_execution(tenant, id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "continuity execution"))?
    .ok_or_else(|| ApiError::NotFound("continuity execution".into()))?;
    let current_head = async {
        state
            .storage
            .continuity()?
            .get_provenance_head(tenant, id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "provenance head"))?;
    Ok(ExactProvenanceBaseline {
        ownership,
        current_head,
    })
}

#[utoipa::path(
    get, path = "/continuity/executions/{id}/provenance/boundary", tag = "continuity",
    params(("id" = ContinuityId, Path), ("tenant_id" = String, Query)),
    responses((status = 200, description = "Current ownership, stored head and append capabilities", body = ExactProvenanceReview))
)]
pub(crate) async fn review_exact_provenance_boundary(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<ContinuityId>,
    Query(query): Query<TenantQuery>,
) -> Result<Json<ExactProvenanceReview>, ApiError> {
    let tenant = query_tenant(&tenant_ctx, &query.tenant_id)?;
    let baseline = exact_provenance_baseline(&state, &tenant, id).await?;
    Ok(Json(ExactProvenanceReview {
        baseline,
        supports_entry_id: true,
    }))
}

#[derive(Debug, Serialize, utoipa::ToSchema)]
pub(crate) struct ExactProvenanceReview {
    #[serde(flatten)]
    baseline: ExactProvenanceBaseline,
    supports_entry_id: bool,
}

#[derive(Debug, Deserialize, utoipa::ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct ExactProvenanceAppend {
    tenant_id: TenantId,
    kind: String,
    payload_sha256: String,
    expected: ExactProvenanceBaseline,
    /// UUID reserved by the caller before dispatch for read-only recovery.
    entry_id: Option<uuid::Uuid>,
}

#[utoipa::path(
    post, path = "/continuity/executions/{id}/provenance/boundary", tag = "continuity",
    params(("id" = ContinuityId, Path)), request_body = ExactProvenanceAppend,
    responses((status = 201, description = "The exact record inserted by this request", body = orch8_types::continuity::ProvenanceEntry),
              (status = 409, description = "The reviewed observation changed"))
)]
pub(crate) async fn append_exact_provenance_boundary(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<ContinuityId>,
    Json(body): Json<ExactProvenanceAppend>,
) -> Result<impl IntoResponse, ApiError> {
    let tenant = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    if body
        .entry_id
        .is_some_and(|id| id.get_version() != Some(uuid::Version::Random))
    {
        return Err(ApiError::InvalidArgument(
            "entry_id must be a random UUID v4".into(),
        ));
    }
    validate_sha256(&body.payload_sha256, "payload_sha256")?;
    let summary = provenance_boundary_summary(&body.kind)?;
    let current = exact_provenance_baseline(&state, &tenant, id).await?;
    if current != body.expected {
        return Err(ApiError::Conflict(
            "reviewed provenance boundary changed".into(),
        ));
    }
    let mut entry = orch8_engine::continuity::build_provenance_entry_with_summary(
        &current.ownership,
        body.kind,
        Some(summary.into()),
        body.payload_sha256,
        current.current_head.map(|head| head.entry_sha256),
        Utc::now(),
    );
    if let Some(entry_id) = body.entry_id {
        entry.id = entry_id;
    }
    if let Some(signer) = state.provenance_signer() {
        entry = orch8_engine::continuity::sign_provenance_entry(
            entry,
            signer.key_id.to_owned(),
            signer.signing_key,
        );
    }
    async { state.storage.continuity()?.append_provenance(&entry).await }
        .await
        .map_err(|error| ApiError::from_storage(error, "provenance append"))?;
    Ok((StatusCode::CREATED, Json(entry)))
}

fn provenance_boundary_summary(kind: &str) -> Result<&'static str, ApiError> {
    match kind {
        "package_identity" => Ok("workflow package identity recorded"),
        "model_selected" => Ok("model routing decision recorded"),
        "terminal_outcome" => Ok("terminal execution outcome recorded"),
        _ => Err(ApiError::InvalidArgument(
            "kind must be package_identity, model_selected, or terminal_outcome".into(),
        )),
    }
}

async fn record_provenance_boundary(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<ContinuityId>,
    Json(body): Json<RecordProvenanceRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    validate_sha256(&body.payload_sha256, "payload_sha256")?;
    let summary = provenance_boundary_summary(&body.kind)?;
    let execution = async {
        state
            .storage
            .continuity()?
            .get_continuity_execution(&tenant_id, id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "continuity execution"))?
    .ok_or_else(|| ApiError::NotFound("continuity execution".into()))?;
    append_provenance_digest(
        &state,
        &execution,
        &body.kind,
        summary,
        &body.payload_sha256,
    )
    .await?;
    let head = async {
        state
            .storage
            .continuity()?
            .get_provenance_head(&tenant_id, id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "provenance head"))?
    .ok_or_else(|| ApiError::Internal("provenance append produced no head".into()))?;
    Ok((StatusCode::CREATED, Json(head)))
}

#[derive(Debug, Deserialize)]
struct VerifyProvenanceQuery {
    tenant_id: String,
    expected_head: Option<String>,
}

async fn verify_provenance(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<ContinuityId>,
    Query(query): Query<VerifyProvenanceQuery>,
) -> Result<Json<orch8_engine::continuity::ProvenanceVerification>, ApiError> {
    let tenant_id = query_tenant(&tenant_ctx, &query.tenant_id)?;
    let entries = async {
        state
            .storage
            .continuity()?
            .list_provenance(&tenant_id, id, 10_000)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "provenance"))?;
    Ok(Json(
        orch8_engine::continuity::verify_provenance_chain_with_keys(
            &entries,
            query.expected_head.as_deref(),
            &state.continuity_trusted_signing_keys,
        ),
    ))
}

#[derive(Debug, Deserialize)]
struct PlacementRequest {
    tenant_id: TenantId,
    #[serde(default)]
    requirements: CapsuleRequirements,
    policy: Option<LocalityPolicy>,
    #[serde(default = "default_classification")]
    classification: DataClassification,
}

const fn default_classification() -> DataClassification {
    DataClassification::Internal
}

async fn choose_placement(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<ContinuityId>,
    Json(body): Json<PlacementRequest>,
) -> Result<Json<PlacementDecision>, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    orch8_engine::placement::validate_requirements(&body.requirements)
        .map_err(|error| ApiError::InvalidArgument(error.to_string()))?;
    if let Some(policy) = &body.policy {
        orch8_engine::placement::validate_policy(policy)
            .map_err(|error| ApiError::InvalidArgument(error.to_string()))?;
    }
    let execution = async {
        state
            .storage
            .continuity()?
            .get_continuity_execution(&tenant_id, id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "continuity execution"))?
    .ok_or_else(|| ApiError::NotFound(format!("continuity execution {id}")))?;
    let now = Utc::now();
    let candidates = orch8_engine::placement::candidate_runtimes(
        state.storage.as_ref(),
        &tenant_id,
        &body.requirements,
        &[execution.owner_runtime_id],
        now,
    )
    .await
    .map_err(|error| ApiError::from_storage(error, "runtime capabilities"))?;
    let decision = orch8_engine::placement::choose_runtime(
        tenant_id,
        id,
        execution.epoch,
        &body.requirements,
        body.policy.as_ref(),
        body.classification,
        &candidates,
        Some(execution.owner_runtime_id),
        now,
    );
    async {
        state
            .storage
            .continuity()?
            .save_placement_decision(&decision)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "placement decision"))?;
    Ok(Json(decision))
}

#[derive(Debug, Deserialize)]
struct CreateInvariantRequest {
    tenant_id: TenantId,
    sequence_id: SequenceId,
    sequence_version: Option<i32>,
    name: String,
    rule: InvariantRule,
    #[serde(default)]
    commit_guard: bool,
}

async fn create_invariant(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Json(body): Json<CreateInvariantRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    if body.name.is_empty() || body.name.len() > 128 {
        return Err(ApiError::InvalidArgument(
            "invariant name must contain between 1 and 128 bytes".into(),
        ));
    }
    let sequence = state
        .storage
        .get_sequence(body.sequence_id)
        .await
        .map_err(|error| ApiError::from_storage(error, "sequence"))?
        .ok_or_else(|| ApiError::NotFound("sequence".into()))?;
    crate::auth::enforce_tenant_access(&tenant_ctx, &sequence.tenant_id, "sequence")?;
    if sequence.tenant_id != tenant_id {
        return Err(ApiError::NotFound("sequence".into()));
    }
    if let InvariantRule::TerminalStateIn { states } = &body.rule
        && (states.is_empty() || states.len() > 16)
    {
        return Err(ApiError::InvalidArgument(
            "terminal-state invariants require between 1 and 16 states".into(),
        ));
    }
    if body.commit_guard && !matches!(&body.rule, InvariantRule::EffectAtMostOnce { .. }) {
        return Err(ApiError::InvalidArgument(
            "commit_guard is supported only for effect_at_most_once invariants".into(),
        ));
    }
    let invariant = WorkflowInvariant {
        id: InvariantId::new(),
        tenant_id,
        sequence_id: body.sequence_id,
        sequence_version: body.sequence_version,
        name: body.name,
        rule: body.rule,
        commit_guard: body.commit_guard,
        enabled: true,
        created_at: Utc::now(),
    };
    async {
        state
            .storage
            .invariants()?
            .create_workflow_invariant(&invariant)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "workflow invariant"))?;
    Ok((StatusCode::CREATED, Json(invariant)))
}

#[derive(Debug, Deserialize)]
struct InvariantQuery {
    tenant_id: String,
    sequence_id: SequenceId,
    sequence_version: i32,
    limit: Option<u32>,
}

async fn list_invariants(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Query(query): Query<InvariantQuery>,
) -> Result<Json<Vec<WorkflowInvariant>>, ApiError> {
    let tenant_id = query_tenant(&tenant_ctx, &query.tenant_id)?;
    let invariants = async {
        state
            .storage
            .invariants()?
            .list_workflow_invariants(
                &tenant_id,
                query.sequence_id,
                query.sequence_version,
                query.limit.unwrap_or(1_000).min(1_000),
            )
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "workflow invariants"))?;
    Ok(Json(invariants))
}

#[derive(Debug, Deserialize)]
pub(crate) struct InvariantRuleQuery {
    tenant_id: String,
    sequence_id: SequenceId,
    sequence_version: i32,
}

#[derive(Debug, serde::Serialize, utoipa::ToSchema)]
pub(crate) struct InvariantRuleLookup {
    tenant_id: TenantId,
    sequence_id: SequenceId,
    sequence_version: i32,
    rule_id: InvariantId,
    rule: Option<WorkflowInvariant>,
}

#[utoipa::path(
    get,
    path = "/continuity/invariants/{rule_id}",
    tag = "continuity",
    params(
        ("rule_id" = InvariantId, Path, description = "Enabled invariant rule ID"),
        ("tenant_id" = String, Query, description = "Rule tenant"),
        ("sequence_id" = SequenceId, Query, description = "Rule sequence ID"),
        ("sequence_version" = i32, Query, description = "Version to test for applicability"),
    ),
    responses(
        (status = 200, description = "Exact enabled rule lookup", body = InvariantRuleLookup),
    )
)]
pub(crate) async fn get_invariant_rule(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(rule_id): Path<InvariantId>,
    Query(query): Query<InvariantRuleQuery>,
) -> Result<Json<InvariantRuleLookup>, ApiError> {
    let tenant_id = query_tenant(&tenant_ctx, &query.tenant_id)?;
    let rule = async {
        state
            .storage
            .invariants()?
            .get_enabled_workflow_invariant(
                &tenant_id,
                query.sequence_id,
                query.sequence_version,
                rule_id,
            )
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "workflow invariant"))?;
    Ok(Json(InvariantRuleLookup {
        tenant_id,
        sequence_id: query.sequence_id,
        sequence_version: query.sequence_version,
        rule_id,
        rule,
    }))
}

#[derive(Debug, Deserialize)]
struct EvaluateInvariantsRequest {
    tenant_id: TenantId,
}

async fn evaluate_invariants(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<ContinuityId>,
    Json(body): Json<EvaluateInvariantsRequest>,
) -> Result<Json<Vec<InvariantResult>>, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    let execution = async {
        state
            .storage
            .continuity()?
            .get_continuity_execution(&tenant_id, id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "continuity execution"))?
    .ok_or_else(|| ApiError::NotFound("continuity execution".into()))?;
    let instance = state
        .storage
        .get_instance(execution.current_instance_id)
        .await
        .map_err(|error| ApiError::from_storage(error, "instance"))?
        .ok_or_else(|| ApiError::NotFound("instance".into()))?;
    let sequence = state
        .storage
        .get_sequence(instance.sequence_id)
        .await
        .map_err(|error| ApiError::from_storage(error, "sequence"))?
        .ok_or_else(|| ApiError::NotFound("sequence".into()))?;
    let (invariants, outputs) = tokio::try_join!(
        async {
            state
                .storage
                .invariants()?
                .list_workflow_invariants(&tenant_id, sequence.id, sequence.version, 10_000)
                .await
        },
        state.storage.get_all_outputs(instance.id),
    )
    .map_err(|error| ApiError::from_storage(error, "invariant evidence"))?;
    let output_paths = collect_output_paths(&outputs);
    let terminal = instance
        .state
        .is_terminal()
        .then(|| instance.state.to_string());
    let evidence = orch8_engine::continuity_advanced::InvariantEvidence {
        receipts: &[],
        terminal_state: terminal.as_deref(),
        budget_breached: None,
        output_paths: &output_paths,
    };
    let results = orch8_engine::continuity_advanced::evaluate_invariants_complete(
        state.storage.as_ref(),
        &tenant_id,
        id,
        execution.epoch,
        &invariants,
        &evidence,
        Utc::now(),
    )
    .await
    .map_err(|error| ApiError::from_storage(error, "complete invariant evidence"))?;
    for result in &results {
        async {
            state
                .storage
                .invariants()?
                .append_invariant_result(&tenant_id, result)
                .await
        }
        .await
        .map_err(|error| ApiError::from_storage(error, "invariant result"))?;
    }
    Ok(Json(results))
}

async fn list_invariant_results(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<ContinuityId>,
    Query(query): Query<TenantQuery>,
) -> Result<Json<Vec<InvariantResult>>, ApiError> {
    let tenant_id = query_tenant(&tenant_ctx, &query.tenant_id)?;
    async {
        state
            .storage
            .continuity()?
            .get_continuity_execution(&tenant_id, id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "continuity execution"))?
    .ok_or_else(|| ApiError::NotFound("continuity execution".into()))?;
    let results = async {
        state
            .storage
            .invariants()?
            .list_invariant_results(&tenant_id, id, 10_000)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "invariant results"))?;
    Ok(Json(results))
}

#[derive(Debug, serde::Serialize, utoipa::ToSchema)]
pub(crate) struct InvariantResultLookup {
    tenant_id: TenantId,
    continuity_id: ContinuityId,
    result_id: InvariantResultId,
    result: Option<InvariantResult>,
}

#[utoipa::path(
    get,
    path = "/continuity/executions/{id}/invariants/results/{result_id}",
    tag = "continuity",
    params(
        ("id" = ContinuityId, Path, description = "Continuity execution ID"),
        ("result_id" = InvariantResultId, Path, description = "Stored invariant report ID"),
        ("tenant_id" = String, Query, description = "Execution tenant"),
    ),
    responses(
        (status = 200, description = "Exact report lookup", body = InvariantResultLookup),
        (status = 404, description = "Continuity execution not found"),
    )
)]
pub(crate) async fn get_invariant_result(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path((id, result_id)): Path<(ContinuityId, InvariantResultId)>,
    Query(query): Query<TenantQuery>,
) -> Result<Json<InvariantResultLookup>, ApiError> {
    let tenant_id = query_tenant(&tenant_ctx, &query.tenant_id)?;
    async {
        state
            .storage
            .continuity()?
            .get_continuity_execution(&tenant_id, id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "continuity execution"))?
    .ok_or_else(|| ApiError::NotFound("continuity execution".into()))?;
    let result = async {
        state
            .storage
            .invariants()?
            .get_invariant_result(&tenant_id, id, result_id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "invariant result"))?;
    Ok(Json(InvariantResultLookup {
        tenant_id,
        continuity_id: id,
        result_id,
        result,
    }))
}

fn collect_output_paths(
    outputs: &[orch8_types::output::BlockOutput],
) -> std::collections::BTreeSet<(orch8_types::ids::BlockId, String)> {
    let mut paths = std::collections::BTreeSet::new();
    for output in outputs.iter().take(10_000) {
        collect_json_paths(&output.block_id, &output.output, "", 0, &mut paths);
    }
    paths
}

fn collect_json_paths(
    block_id: &orch8_types::ids::BlockId,
    value: &serde_json::Value,
    prefix: &str,
    depth: u8,
    paths: &mut std::collections::BTreeSet<(orch8_types::ids::BlockId, String)>,
) {
    if depth >= 16 || paths.len() >= 100_000 {
        return;
    }
    if !prefix.is_empty() {
        paths.insert((block_id.clone(), prefix.to_owned()));
    }
    if let Some(object) = value.as_object() {
        for (key, child) in object.iter().take(1_000) {
            let next = if prefix.is_empty() {
                key.clone()
            } else {
                format!("{prefix}.{key}")
            };
            collect_json_paths(block_id, child, &next, depth + 1, paths);
        }
    }
}

#[derive(Debug, Deserialize)]
struct AppendEvaluationRequest {
    tenant_id: TenantId,
    evaluator: String,
    score_millipoints: i64,
    sample_size: u64,
    #[serde(default)]
    deferred: bool,
    #[serde(default)]
    outcome: EvaluationOutcome,
    #[serde(default)]
    scope: EvaluationScope,
    evidence_sha256: String,
}

async fn append_evaluation(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<ContinuityId>,
    Json(body): Json<AppendEvaluationRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    if body.evaluator.is_empty() || body.evaluator.len() > 128 || body.sample_size == 0 {
        return Err(ApiError::InvalidArgument(
            "evaluation requires bounded scope fields and a positive sample_size".into(),
        ));
    }
    validate_sha256(&body.evidence_sha256, "evidence_sha256")?;
    validate_evaluation_scope(&body.scope)?;
    if async {
        state
            .storage
            .continuity()?
            .get_continuity_execution(&tenant_id, id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "continuity execution"))?
    .is_none()
    {
        return Err(ApiError::NotFound("continuity execution".into()));
    }
    let dedupe_material = serde_json::to_vec(&serde_json::json!({
        "tenant_id": &tenant_id,
        "continuity_id": id,
        "evaluator": &body.evaluator,
        "scope": &body.scope,
        "evidence_sha256": &body.evidence_sha256,
    }))
    .map_err(|error| ApiError::Internal(error.to_string()))?;
    let dedupe_key = hex_sha256(&dedupe_material);
    let score = EvaluationScore {
        id: EvaluationId::new(),
        tenant_id,
        continuity_id: id,
        evaluator: body.evaluator,
        score_millipoints: body.score_millipoints,
        sample_size: body.sample_size,
        deferred: body.deferred,
        outcome: body.outcome,
        scope: body.scope,
        dedupe_key,
        evidence_sha256: body.evidence_sha256,
        created_at: Utc::now(),
    };
    let inserted = async {
        state
            .storage
            .evaluation()?
            .append_evaluation_score(&score)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "evaluation score"))?;
    if !inserted {
        return Err(ApiError::Conflict("evaluation was already recorded".into()));
    }
    Ok((StatusCode::CREATED, Json(score)))
}

async fn list_evaluations(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<ContinuityId>,
    Query(query): Query<TenantQuery>,
) -> Result<Json<Vec<EvaluationScore>>, ApiError> {
    let tenant_id = query_tenant(&tenant_ctx, &query.tenant_id)?;
    let scores = async {
        state
            .storage
            .evaluation()?
            .list_evaluation_scores(&tenant_id, id, 10_000)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "evaluation scores"))?;
    Ok(Json(scores))
}

#[derive(Debug, Deserialize)]
struct ReserveBudgetRequest {
    tenant_id: TenantId,
    requested: orch8_types::instance::BudgetUsage,
    estimation_version: String,
}

async fn reserve_execution_budget(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<ContinuityId>,
    Json(body): Json<ReserveBudgetRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    if body.estimation_version.is_empty() || body.estimation_version.len() > 128 {
        return Err(ApiError::InvalidArgument(
            "estimation_version must contain between 1 and 128 bytes".into(),
        ));
    }
    let (execution, instance) = continuity_instance(&state, &tenant_id, id).await?;
    let budget = instance.budget.ok_or_else(|| {
        ApiError::Conflict("execution has no configured multidimensional budget".into())
    })?;
    let reservation = BudgetReservation {
        id: BudgetReservationId::new(),
        tenant_id,
        continuity_id: id,
        epoch: execution.epoch,
        requested: body.requested,
        actual: None,
        estimation_version: body.estimation_version,
        state: ReservationState::Reserved,
        created_at: Utc::now(),
    };
    let reserved = state
        .storage
        .reserve_budget(&reservation, &budget)
        .await
        .map_err(|error| ApiError::from_storage(error, "budget reservation"))?;
    if !reserved {
        return Err(ApiError::Conflict(
            "budget reservation is stale, negative, or exceeds a hard limit".into(),
        ));
    }
    Ok((StatusCode::CREATED, Json(reservation)))
}

#[derive(Debug, Deserialize)]
pub(crate) struct BudgetReservationsQuery {
    tenant_id: String,
    reservation_id: Option<BudgetReservationId>,
}

#[utoipa::path(get, path = "/continuity/executions/{id}/budget-reservations", tag = "continuity",
    params(
        ("id" = uuid::Uuid, Path, description = "Continuity execution ID"),
        ("tenant_id" = String, Query, description = "Tenant that owns the execution"),
        ("reservation_id" = Option<uuid::Uuid>, Query, description = "Find one stored reservation by ID, including outside the recent inventory"),
    ),
    responses((status = 200, description = "Up to 1,000 recent records, or zero or one scoped record for an exact ID lookup",
        body = Vec<BudgetReservation>,
        headers(("x-orch8-budget-reservation-lookup" = String, description = "The requested UUID when an exact lookup was performed"))))
)]
pub(crate) async fn list_execution_budget_reservations(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<ContinuityId>,
    Query(query): Query<BudgetReservationsQuery>,
) -> Result<impl IntoResponse, ApiError> {
    let tenant_id = query_tenant(&tenant_ctx, &query.tenant_id)?;
    continuity_instance(&state, &tenant_id, id).await?;
    let mut headers = HeaderMap::new();
    if let Some(reservation_id) = query.reservation_id {
        let record = state
            .storage
            .get_budget_reservation(&tenant_id, reservation_id)
            .await
            .map_err(|error| ApiError::from_storage(error, "budget reservation"))?
            .filter(|record| record.tenant_id == tenant_id && record.continuity_id == id);
        headers.insert(
            "x-orch8-budget-reservation-lookup",
            HeaderValue::from_str(&reservation_id.to_string()).expect("UUID is ASCII"),
        );
        return Ok((headers, Json(record.into_iter().collect())));
    }
    let records = state
        .storage
        .list_budget_reservations(&tenant_id, id, 1_000)
        .await
        .map_err(|error| ApiError::from_storage(error, "budget reservations"))?;
    Ok((headers, Json(records)))
}

#[derive(Debug, Deserialize)]
struct ReconcileBudgetRequest {
    tenant_id: TenantId,
    actual: orch8_types::instance::BudgetUsage,
}

#[derive(Debug, Deserialize)]
struct ReleaseBudgetRequest {
    tenant_id: TenantId,
}

async fn reconcile_execution_budget(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path((id, reservation_id)): Path<(ContinuityId, BudgetReservationId)>,
    Json(body): Json<ReconcileBudgetRequest>,
) -> Result<Json<BudgetReservation>, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    let mut reservation = active_budget_reservation(&state, &tenant_id, id, reservation_id).await?;
    orch8_engine::continuity_advanced::reconcile_budget(&mut reservation, body.actual)
        .map_err(|error| ApiError::InvalidArgument(error.to_string()))?;
    settle_budget_reservation(&state, &reservation).await?;
    Ok(Json(reservation))
}

async fn release_execution_budget(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path((id, reservation_id)): Path<(ContinuityId, BudgetReservationId)>,
    Json(body): Json<ReleaseBudgetRequest>,
) -> Result<Json<BudgetReservation>, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    let mut reservation = active_budget_reservation(&state, &tenant_id, id, reservation_id).await?;
    reservation.state = ReservationState::Released;
    settle_budget_reservation(&state, &reservation).await?;
    Ok(Json(reservation))
}

async fn active_budget_reservation(
    state: &AppState,
    tenant_id: &TenantId,
    continuity_id: ContinuityId,
    reservation_id: BudgetReservationId,
) -> Result<BudgetReservation, ApiError> {
    let (execution, _) = continuity_instance(state, tenant_id, continuity_id).await?;
    let reservation = state
        .storage
        .get_budget_reservation(tenant_id, reservation_id)
        .await
        .map_err(|error| ApiError::from_storage(error, "budget reservation"))?
        .ok_or_else(|| ApiError::NotFound("budget reservation".into()))?;
    if reservation.continuity_id != continuity_id || reservation.epoch != execution.epoch {
        return Err(ApiError::Conflict(
            "budget reservation belongs to a stale execution epoch".into(),
        ));
    }
    if reservation.state != ReservationState::Reserved {
        return Err(ApiError::Conflict(
            "budget reservation was already settled".into(),
        ));
    }
    Ok(reservation)
}

async fn settle_budget_reservation(
    state: &AppState,
    reservation: &BudgetReservation,
) -> Result<(), ApiError> {
    let settled = state
        .storage
        .settle_budget_reservation(reservation)
        .await
        .map_err(|error| ApiError::from_storage(error, "budget reservation"))?;
    if !settled {
        return Err(ApiError::Conflict(
            "budget reservation was settled concurrently".into(),
        ));
    }
    Ok(())
}

#[derive(Debug, Deserialize)]
struct CreateAttentionRequest {
    tenant_id: TenantId,
    continuity_id: ContinuityId,
    required_skills: Vec<String>,
    classification: DataClassification,
    #[serde(default)]
    allowed_regions: Vec<String>,
    priority: u8,
    deadline: chrono::DateTime<Utc>,
    estimated_attention_units: i64,
}

async fn create_attention_task(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Json(body): Json<CreateAttentionRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    let now = Utc::now();
    if body.required_skills.is_empty()
        || body.required_skills.len() > 32
        || body.priority > 3
        || body.estimated_attention_units <= 0
        || body.deadline <= now
        || body.deadline > now + Duration::days(30)
    {
        return Err(ApiError::InvalidArgument(
            "attention task has invalid skills, priority, units, or deadline".into(),
        ));
    }
    let (execution, instance) = continuity_instance(&state, &tenant_id, body.continuity_id).await?;
    let task_id = AttentionTaskId::new();
    let mut budget_reservation = instance.budget.as_ref().map(|budget| {
        (
            budget,
            BudgetReservation {
                id: BudgetReservationId::from_uuid(task_id.into_uuid()),
                tenant_id: tenant_id.clone(),
                continuity_id: body.continuity_id,
                epoch: execution.epoch,
                requested: orch8_types::instance::BudgetUsage {
                    attention_units: body.estimated_attention_units,
                    ..orch8_types::instance::BudgetUsage::default()
                },
                actual: None,
                estimation_version: "attention-task-v1".into(),
                state: ReservationState::Reserved,
                created_at: now,
            },
        )
    });
    if let Some((budget, reservation)) = &budget_reservation {
        let reserved = state
            .storage
            .reserve_budget(reservation, budget)
            .await
            .map_err(|error| ApiError::from_storage(error, "attention budget"))?;
        if !reserved {
            return Err(ApiError::Conflict(
                "attention task exceeds the remaining execution budget".into(),
            ));
        }
    }
    let task = AttentionTask {
        id: task_id,
        tenant_id,
        continuity_id: body.continuity_id,
        required_skills: body.required_skills,
        classification: body.classification,
        allowed_regions: body.allowed_regions,
        priority: body.priority,
        deadline: body.deadline,
        estimated_attention_units: body.estimated_attention_units,
        state: AttentionState::Pending,
        assignee: None,
        lease_expires_at: None,
        budget_reservation_id: budget_reservation
            .as_ref()
            .map(|(_, reservation)| reservation.id),
        decision_sha256: None,
        decided_at: None,
    };
    if let Err(create_error) = state.storage.create_attention_task(&task).await {
        if let Some((_, reservation)) = &mut budget_reservation {
            reservation.state = ReservationState::Released;
            match state.storage.settle_budget_reservation(reservation).await {
                Ok(true) => {}
                Ok(false) => tracing::warn!(
                    task_id = %task_id,
                    reservation_id = %reservation.id,
                    "attention task create failed and its budget reservation was already settled"
                ),
                Err(error) => tracing::warn!(
                    %error,
                    task_id = %task_id,
                    reservation_id = %reservation.id,
                    "attention task create failed and budget release also failed"
                ),
            }
        }
        return Err(ApiError::from_storage(create_error, "attention task"));
    }
    Ok((StatusCode::CREATED, Json(task)))
}

#[derive(Debug, Deserialize)]
struct AssignAttentionRequest {
    tenant_id: TenantId,
    reviewers: Vec<ReviewerCapabilities>,
    lease_seconds: i64,
}

async fn assign_attention_task(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<AttentionTaskId>,
    Json(body): Json<AssignAttentionRequest>,
) -> Result<Json<AttentionTask>, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    if body.reviewers.len() > 1_000 || !(1..=86_400).contains(&body.lease_seconds) {
        return Err(ApiError::InvalidArgument(
            "attention assignment has too many reviewers or an invalid lease".into(),
        ));
    }
    let task = state
        .storage
        .get_attention_task(&tenant_id, id)
        .await
        .map_err(|error| ApiError::from_storage(error, "attention task"))?
        .ok_or_else(|| ApiError::NotFound("attention task".into()))?;
    let now = Utc::now();
    let expired_assignment = task.state == AttentionState::Assigned
        && task.lease_expires_at.is_some_and(|expires| expires <= now);
    let mut assigned = task.clone();
    if expired_assignment {
        assigned.state = AttentionState::Pending;
        assigned.assignee = None;
        assigned.lease_expires_at = None;
    }
    if orch8_engine::continuity_advanced::assign_attention_task(
        &mut assigned,
        &body.reviewers,
        now,
        body.lease_seconds,
    )
    .is_none()
    {
        return Err(ApiError::Conflict(
            "no eligible reviewer is available".into(),
        ));
    }
    let claimed = if expired_assignment {
        state
            .storage
            .reassign_expired_attention_task(&task, &assigned, now)
            .await
    } else {
        state
            .storage
            .claim_attention_task(&tenant_id, &task, &assigned, now)
            .await
    }
    .map_err(|error| ApiError::from_storage(error, "attention task"))?;
    if !claimed {
        return Err(ApiError::Conflict(
            "attention task was assigned concurrently".into(),
        ));
    }
    let execution = async {
        state
            .storage
            .continuity()?
            .get_continuity_execution(&tenant_id, assigned.continuity_id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "continuity execution"))?
    .ok_or_else(|| ApiError::NotFound("continuity execution".into()))?;
    append_provenance_boundary(
        &state,
        &execution,
        "human_assignment",
        "human review assigned",
        &assigned,
    )
    .await?;
    Ok(Json(assigned))
}

#[derive(Debug, Deserialize)]
struct DecideAttentionRequest {
    tenant_id: TenantId,
    reviewer_id: String,
    decision_sha256: String,
}

async fn decide_attention_task(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<AttentionTaskId>,
    Json(body): Json<DecideAttentionRequest>,
) -> Result<Json<AttentionTask>, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    if body.reviewer_id.is_empty() || body.reviewer_id.len() > 128 {
        return Err(ApiError::InvalidArgument(
            "reviewer_id must contain between 1 and 128 bytes".into(),
        ));
    }
    validate_sha256(&body.decision_sha256, "decision_sha256")?;
    let task = state
        .storage
        .get_attention_task(&tenant_id, id)
        .await
        .map_err(|error| ApiError::from_storage(error, "attention task"))?
        .ok_or_else(|| ApiError::NotFound("attention task".into()))?;
    if task.state != AttentionState::Assigned
        || task.assignee.as_deref() != Some(body.reviewer_id.as_str())
    {
        return Err(ApiError::Conflict(
            "attention task is not leased to this reviewer".into(),
        ));
    }
    let now = Utc::now();
    let mut decided = task.clone();
    decided.state = AttentionState::Decided;
    decided.decision_sha256 = Some(body.decision_sha256);
    decided.decided_at = Some(now);
    let settled = state
        .storage
        .decide_attention_task(&task, &decided, now)
        .await
        .map_err(|error| ApiError::from_storage(error, "attention decision"))?;
    if !settled {
        return Err(ApiError::Conflict(
            "attention lease expired or the task was decided concurrently".into(),
        ));
    }
    if let Some(reservation_id) = decided.budget_reservation_id {
        reconcile_attention_budget(&state, &tenant_id, id, reservation_id).await;
    }
    let execution = async {
        state
            .storage
            .continuity()?
            .get_continuity_execution(&tenant_id, decided.continuity_id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "continuity execution"))?
    .ok_or_else(|| ApiError::NotFound("continuity execution".into()))?;
    append_provenance_boundary(
        &state,
        &execution,
        "human_decision",
        "human review decision hash recorded",
        &decided,
    )
    .await?;
    Ok(Json(decided))
}

async fn reconcile_attention_budget(
    state: &AppState,
    tenant_id: &TenantId,
    task_id: AttentionTaskId,
    reservation_id: BudgetReservationId,
) {
    let mut reservation = match state
        .storage
        .get_budget_reservation(tenant_id, reservation_id)
        .await
    {
        Ok(Some(reservation)) if reservation.state == ReservationState::Reserved => reservation,
        Ok(_) => return,
        Err(error) => {
            tracing::warn!(%error, %task_id, %reservation_id, "attention budget lookup failed");
            return;
        }
    };
    let actual = reservation.requested;
    if let Err(error) =
        orch8_engine::continuity_advanced::reconcile_budget(&mut reservation, actual)
    {
        tracing::warn!(%error, %task_id, %reservation_id, "attention budget reconciliation was invalid");
        return;
    }
    match state.storage.settle_budget_reservation(&reservation).await {
        Ok(true) => {}
        Ok(false) => tracing::warn!(
            %task_id,
            %reservation_id,
            "attention budget was settled concurrently"
        ),
        Err(error) => tracing::warn!(
            %error,
            %task_id,
            %reservation_id,
            "attention budget settlement failed"
        ),
    }
}

fn validate_sha256(value: &str, field: &str) -> Result<(), ApiError> {
    if value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        Ok(())
    } else {
        Err(ApiError::InvalidArgument(format!(
            "{field} must be a 64-character hexadecimal digest"
        )))
    }
}

fn validate_evaluation_scope(scope: &EvaluationScope) -> Result<(), ApiError> {
    if scope
        .model
        .as_ref()
        .is_some_and(|model| model.is_empty() || model.len() > 256)
    {
        return Err(ApiError::InvalidArgument(
            "evaluation scope model must contain between 1 and 256 bytes".into(),
        ));
    }
    if let Some(hash) = &scope.prompt_sha256 {
        validate_sha256(hash, "scope.prompt_sha256")?;
    }
    if let Some(hash) = &scope.toolset_sha256 {
        validate_sha256(hash, "scope.toolset_sha256")?;
    }
    Ok(())
}

#[derive(Debug, Deserialize)]
struct ContinuityCheckpointQuery {
    tenant_id: String,
    limit: Option<u32>,
}

async fn list_continuity_checkpoints(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<ContinuityId>,
    Query(query): Query<ContinuityCheckpointQuery>,
) -> Result<Json<Vec<CheckpointBoundary>>, ApiError> {
    let tenant_id = query_tenant(&tenant_ctx, &query.tenant_id)?;
    let checkpoints = continuity_checkpoint_records(
        &state,
        &tenant_id,
        id,
        query.limit.unwrap_or(1_000).min(1_000),
    )
    .await?;
    Ok(Json(
        checkpoints
            .into_iter()
            .map(|checkpoint| checkpoint.boundary)
            .collect(),
    ))
}

struct ContinuityCheckpointRecord {
    boundary: CheckpointBoundary,
    checkpoint: orch8_types::checkpoint::Checkpoint,
    instance: Arc<orch8_types::instance::TaskInstance>,
    sequence: Arc<orch8_types::sequence::SequenceDefinition>,
}

#[derive(Debug, Serialize)]
struct CheckpointStateChange {
    path: String,
    before: serde_json::Value,
    after: serde_json::Value,
}

#[derive(Debug, Serialize)]
struct ContinuityCheckpointDetail {
    boundary: CheckpointBoundary,
    checkpoint_data: serde_json::Value,
    previous_checkpoint_id: Option<uuid::Uuid>,
    redacted_state_diff: Vec<CheckpointStateChange>,
}

async fn get_continuity_checkpoint(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path((id, checkpoint_id)): Path<(ContinuityId, uuid::Uuid)>,
    Query(query): Query<TenantQuery>,
) -> Result<Json<ContinuityCheckpointDetail>, ApiError> {
    let tenant_id = query_tenant(&tenant_ctx, &query.tenant_id)?;
    let records = continuity_checkpoint_records(&state, &tenant_id, id, 10_000).await?;
    let position = records
        .iter()
        .position(|record| record.checkpoint.id == checkpoint_id)
        .ok_or_else(|| ApiError::NotFound("checkpoint".into()))?;
    let current = &records[position];
    let previous = position.checked_sub(1).and_then(|index| records.get(index));
    let redaction = orch8_types::redaction::RedactionPolicy::default();
    let before = previous.map_or_else(
        || serde_json::json!({}),
        |record| redaction.redacted(&record.checkpoint.checkpoint_data),
    );
    let after = redaction.redacted(&current.checkpoint.checkpoint_data);
    let mut redacted_state_diff = Vec::new();
    collect_checkpoint_changes("", &before, &after, 0, &mut redacted_state_diff);
    Ok(Json(ContinuityCheckpointDetail {
        boundary: current.boundary.clone(),
        checkpoint_data: current.checkpoint.checkpoint_data.clone(),
        previous_checkpoint_id: previous.map(|record| record.checkpoint.id),
        redacted_state_diff,
    }))
}

fn collect_checkpoint_changes(
    path: &str,
    before: &serde_json::Value,
    after: &serde_json::Value,
    depth: usize,
    changes: &mut Vec<CheckpointStateChange>,
) {
    const MAX_CHANGES: usize = 1_000;
    const MAX_DEPTH: usize = 32;
    if before == after || changes.len() >= MAX_CHANGES {
        return;
    }
    if depth >= MAX_DEPTH {
        changes.push(CheckpointStateChange {
            path: path.to_owned(),
            before: before.clone(),
            after: after.clone(),
        });
        return;
    }
    match (before, after) {
        (serde_json::Value::Object(left), serde_json::Value::Object(right)) => {
            let keys: std::collections::BTreeSet<_> = left
                .keys()
                .chain(right.keys())
                .map(String::as_str)
                .collect();
            for key in keys {
                let child_path = if path.is_empty() {
                    key.to_owned()
                } else {
                    format!("{path}.{key}")
                };
                collect_checkpoint_changes(
                    &child_path,
                    left.get(key).unwrap_or(&serde_json::Value::Null),
                    right.get(key).unwrap_or(&serde_json::Value::Null),
                    depth + 1,
                    changes,
                );
                if changes.len() >= MAX_CHANGES {
                    break;
                }
            }
        }
        (serde_json::Value::Object(left), serde_json::Value::Null) => {
            for (key, value) in left {
                let child_path = if path.is_empty() {
                    key.clone()
                } else {
                    format!("{path}.{key}")
                };
                collect_checkpoint_changes(
                    &child_path,
                    value,
                    &serde_json::Value::Null,
                    depth + 1,
                    changes,
                );
                if changes.len() >= MAX_CHANGES {
                    break;
                }
            }
        }
        (serde_json::Value::Null, serde_json::Value::Object(right)) => {
            for (key, value) in right {
                let child_path = if path.is_empty() {
                    key.clone()
                } else {
                    format!("{path}.{key}")
                };
                collect_checkpoint_changes(
                    &child_path,
                    &serde_json::Value::Null,
                    value,
                    depth + 1,
                    changes,
                );
                if changes.len() >= MAX_CHANGES {
                    break;
                }
            }
        }
        _ => changes.push(CheckpointStateChange {
            path: path.to_owned(),
            before: before.clone(),
            after: after.clone(),
        }),
    }
}

async fn continuity_checkpoint_records(
    state: &AppState,
    tenant_id: &TenantId,
    continuity_id: ContinuityId,
    limit: u32,
) -> Result<Vec<ContinuityCheckpointRecord>, ApiError> {
    async {
        state
            .storage
            .continuity()?
            .get_continuity_execution(tenant_id, continuity_id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "continuity execution"))?
    .ok_or_else(|| ApiError::NotFound("continuity execution".into()))?;
    let locations = async {
        state
            .storage
            .continuity()?
            .list_continuity_locations(tenant_id, continuity_id, 10_000)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "continuity locations"))?;
    let mut records = Vec::new();
    for location in locations {
        let remaining = usize::try_from(limit)
            .unwrap_or(usize::MAX)
            .saturating_sub(records.len());
        if remaining == 0 {
            break;
        }
        let instance = state
            .storage
            .get_instance(location.instance_id)
            .await
            .map_err(|error| ApiError::from_storage(error, "checkpoint instance"))?
            .ok_or_else(|| ApiError::NotFound("checkpoint instance".into()))?;
        if &instance.tenant_id != tenant_id {
            return Err(ApiError::NotFound("checkpoint instance".into()));
        }
        let sequence = state
            .storage
            .get_sequence(instance.sequence_id)
            .await
            .map_err(|error| ApiError::from_storage(error, "checkpoint sequence"))?
            .ok_or_else(|| ApiError::NotFound("checkpoint sequence".into()))?;
        let checkpoints = async {
            state
                .storage
                .resources()?
                .list_checkpoints(
                    instance.id,
                    u32::try_from(remaining).unwrap_or(u32::MAX).min(1_000),
                )
                .await
        }
        .await
        .map_err(|error| ApiError::from_storage(error, "checkpoints"))?;
        let instance = Arc::new(instance);
        let sequence = Arc::new(sequence);
        for checkpoint in checkpoints {
            records.push(ContinuityCheckpointRecord {
                boundary: checkpoint_boundary(
                    continuity_id,
                    location.epoch,
                    &sequence,
                    &checkpoint,
                )?,
                checkpoint,
                instance: Arc::clone(&instance),
                sequence: Arc::clone(&sequence),
            });
        }
    }
    records.sort_by_key(|record| (record.boundary.epoch, record.boundary.created_at));
    Ok(records)
}

async fn find_continuity_checkpoint(
    state: &AppState,
    tenant_id: &TenantId,
    continuity_id: ContinuityId,
    checkpoint_id: uuid::Uuid,
) -> Result<ContinuityCheckpointRecord, ApiError> {
    continuity_checkpoint_records(state, tenant_id, continuity_id, 10_000)
        .await?
        .into_iter()
        .find(|record| record.checkpoint.id == checkpoint_id)
        .ok_or_else(|| ApiError::NotFound("checkpoint".into()))
}

pub(crate) async fn latest_continuity_checkpoint_id(
    state: &AppState,
    tenant_id: &TenantId,
    continuity_id: ContinuityId,
) -> Result<Option<uuid::Uuid>, ApiError> {
    Ok(
        continuity_checkpoint_records(state, tenant_id, continuity_id, 10_000)
            .await?
            .last()
            .map(|record| record.checkpoint.id),
    )
}

async fn continuity_instance(
    state: &AppState,
    tenant_id: &TenantId,
    continuity_id: ContinuityId,
) -> Result<(ContinuityExecution, orch8_types::instance::TaskInstance), ApiError> {
    let execution = async {
        state
            .storage
            .continuity()?
            .get_continuity_execution(tenant_id, continuity_id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "continuity execution"))?
    .ok_or_else(|| ApiError::NotFound("continuity execution".into()))?;
    let instance = state
        .storage
        .get_instance(execution.current_instance_id)
        .await
        .map_err(|error| ApiError::from_storage(error, "instance"))?
        .ok_or_else(|| ApiError::NotFound("instance".into()))?;
    if &instance.tenant_id != tenant_id {
        return Err(ApiError::NotFound("instance".into()));
    }
    Ok((execution, instance))
}

fn checkpoint_boundary(
    continuity_id: ContinuityId,
    epoch: ExecutionEpoch,
    sequence: &orch8_types::sequence::SequenceDefinition,
    checkpoint: &orch8_types::checkpoint::Checkpoint,
) -> Result<CheckpointBoundary, ApiError> {
    let block = checkpoint
        .checkpoint_data
        .get("safe_boundary")
        .or_else(|| checkpoint.checkpoint_data.get("block_id"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or("unknown_boundary");
    let canonical = orch8_publisher::manifest::canonical_json(&checkpoint.checkpoint_data)
        .map_err(|error| ApiError::Internal(error.to_string()))?;
    Ok(CheckpointBoundary {
        checkpoint_id: checkpoint.id,
        instance_id: checkpoint.instance_id,
        continuity_id,
        epoch,
        sequence_id: sequence.id,
        sequence_version: sequence.version,
        block_id: orch8_types::ids::BlockId::new(block),
        checkpoint_sha256: hex_sha256(canonical.as_bytes()),
        // Historical provenance heads were not stored on legacy checkpoints;
        // absence stays explicit instead of attaching the current head.
        provenance_head: None,
        created_at: checkpoint.created_at,
    })
}

/// Where a delegation stands, as its hosting runtime reads it.
#[derive(Debug, Serialize)]
struct DelegationStatusResponse {
    delegation_id: uuid::Uuid,
    /// `pending` (in the destination's mailbox), `claimed` (a destination
    /// holds the lease), `completed`, or `failed`.
    status: String,
    delegation: DeviceDelegation,
    parent_instance_id: serde_json::Value,
    /// Current owner and epoch of the parent execution: the hosting runtime
    /// integrates the outcome only while it still owns the parent at the
    /// delegation's epoch.
    #[serde(skip_serializing_if = "Option::is_none")]
    parent_owner_runtime_id: Option<RuntimeId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    parent_epoch_now: Option<ExecutionEpoch>,
    #[serde(skip_serializing_if = "Option::is_none")]
    mailbox_task_id: Option<uuid::Uuid>,
    /// The integrated outcome (`status`, `runtime_id`, `output` | `error`).
    #[serde(skip_serializing_if = "Option::is_none")]
    result: Option<serde_json::Value>,
}

/// `GET /continuity/delegations/{id}` — the outcome of a delegation whose
/// parent is hosted by a runtime (read by that runtime to resume its parked
/// step). Idempotent; answers the same until the proxy is purged.
async fn get_delegation(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    binding: crate::browser_sessions::OptionalBinding,
    Path(id): Path<uuid::Uuid>,
    Query(query): Query<TenantQuery>,
) -> Result<Json<DelegationStatusResponse>, ApiError> {
    let tenant_id = query_tenant(&tenant_ctx, &query.tenant_id)?;
    let proxy = state
        .storage
        .get_instance(InstanceId::from_uuid(id))
        .await
        .map_err(|error| ApiError::from_storage(error, "delegation"))?
        .filter(|instance| {
            instance.tenant_id == tenant_id
                && orch8_engine::delegation::is_delegation_proxy(instance)
        })
        .ok_or_else(|| ApiError::NotFound(format!("delegation {id}")))?;
    let marker = &proxy.metadata[orch8_engine::delegation::DELEGATION_PROXY_KEY];
    let delegation: DeviceDelegation = serde_json::from_value(marker["delegation"].clone())
        .map_err(|error| ApiError::Internal(format!("corrupt delegation proxy: {error}")))?;
    // A device session reads only delegations its runtime is the source or
    // the destination of; any other is indistinguishable from a missing one.
    if let Some(device) = crate::browser_sessions::device_binding(&binding)
        && delegation.source_runtime_id != device.runtime_id
        && delegation.destination_runtime_id != device.runtime_id
    {
        return Err(ApiError::NotFound(format!("delegation {id}")));
    }
    let block_id = orch8_engine::delegation::delegation_block_id(&delegation);
    let result = state
        .storage
        .get_block_output(proxy.id, &block_id)
        .await
        .map_err(|error| ApiError::from_storage(error, "delegation result"))?
        .map(|output| output.output);
    let tasks = state
        .storage
        .list_worker_tasks(
            &orch8_types::worker_filter::WorkerTaskFilter {
                instance_id: Some(proxy.id),
                ..orch8_types::worker_filter::WorkerTaskFilter::default()
            },
            &orch8_types::filter::Pagination::default(),
        )
        .await
        .map_err(|error| ApiError::from_storage(error, "delegation mailbox"))?;
    let mailbox = tasks
        .iter()
        .find(|task| orch8_engine::delegation::is_delegation_task(task));
    let status = match (&result, mailbox.map(|task| task.state)) {
        (Some(result), _) => result["status"].as_str().unwrap_or("failed").to_owned(),
        (None, Some(orch8_types::worker::WorkerTaskState::Claimed)) => "claimed".to_owned(),
        _ => "pending".to_owned(),
    };
    let execution = async {
        state
            .storage
            .continuity()?
            .get_continuity_execution(&tenant_id, delegation.parent_continuity_id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "delegation execution"))?;
    Ok(Json(DelegationStatusResponse {
        delegation_id: id,
        status,
        parent_instance_id: marker["parent_instance_id"].clone(),
        parent_owner_runtime_id: execution
            .as_ref()
            .map(|execution| execution.owner_runtime_id),
        parent_epoch_now: execution.as_ref().map(|execution| execution.epoch),
        mailbox_task_id: mailbox.map(|task| task.id),
        result,
        delegation,
    }))
}

#[cfg(test)]
mod protocol_tests;
