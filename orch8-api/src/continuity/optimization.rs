use super::*;

#[derive(Debug, Deserialize)]
pub(super) struct ChooseProviderRequest {
    tenant_id: Option<TenantId>,
    continuity_id: Option<ContinuityId>,
    candidates: Vec<ProviderCandidate>,
    #[serde(default)]
    allowed_regions: std::collections::BTreeSet<String>,
    max_price_microunits: Option<i64>,
    max_latency_ms: Option<u64>,
    minimum_quality_millipoints: Option<i64>,
    #[serde(default)]
    require_idempotency: bool,
    prior_provider: Option<String>,
    #[serde(default)]
    operation_idempotent: bool,
    #[serde(default)]
    effect_policy_approved: bool,
    cohort_key: String,
}

pub(super) async fn choose_provider(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Json(body): Json<ChooseProviderRequest>,
) -> Result<Json<orch8_types::continuity_advanced::ProviderDecision>, ApiError> {
    if body.candidates.len() > 1_000
        || body.allowed_regions.len() > 256
        || body.cohort_key.is_empty()
        || body.cohort_key.len() > 256
    {
        return Err(ApiError::PayloadTooLarge(
            "provider candidates, regions, or cohort key exceed bounded limits".into(),
        ));
    }
    if body.tenant_id.is_some() != body.continuity_id.is_some() {
        return Err(ApiError::InvalidArgument(
            "tenant_id and continuity_id must be supplied together".into(),
        ));
    }
    if let Some(tenant_id) = &body.tenant_id {
        crate::auth::enforce_tenant_create(&tenant_ctx, tenant_id)?;
    }
    if body.candidates.iter().any(|candidate| {
        candidate.provider.is_empty()
            || candidate.provider.len() > 128
            || candidate.model.is_empty()
            || candidate.model.len() > 256
            || candidate.region.is_empty()
            || candidate.region.len() > 128
            || candidate.pricing_version.is_empty()
            || candidate.pricing_version.len() > 128
            || candidate.price_microunits < 0
            || candidate.quality_millipoints < 0
            || candidate.quality_millipoints > 1_000
    }) {
        return Err(ApiError::InvalidArgument(
            "provider candidates contain invalid identity, pricing, region, or quality data".into(),
        ));
    }
    if body.max_price_microunits.is_some_and(|value| value < 0)
        || body
            .minimum_quality_millipoints
            .is_some_and(|value| !(0..=1_000).contains(&value))
        || body
            .prior_provider
            .as_ref()
            .is_some_and(|provider| provider.is_empty() || provider.len() > 128)
    {
        return Err(ApiError::InvalidArgument(
            "provider requirements contain invalid bounds".into(),
        ));
    }
    let decision = orch8_engine::continuity_advanced::choose_provider(
        &body.candidates,
        &orch8_engine::continuity_advanced::ProviderRequirements {
            allowed_regions: body.allowed_regions,
            max_price_microunits: body.max_price_microunits,
            max_latency_ms: body.max_latency_ms,
            minimum_quality_millipoints: body.minimum_quality_millipoints,
            require_idempotency: body.require_idempotency,
            prior_provider: body.prior_provider,
            operation_idempotent: body.operation_idempotent,
            effect_policy_approved: body.effect_policy_approved,
        },
        &body.cohort_key,
        Utc::now(),
    );
    if let (Some(tenant_id), Some(continuity_id)) = (&body.tenant_id, body.continuity_id) {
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
        append_provenance_boundary(
            &state,
            &execution,
            "provider_selected",
            "provider routing decision recorded",
            &decision,
        )
        .await?;
    }
    Ok(Json(decision))
}

#[derive(Debug, Deserialize)]
pub(super) struct OptimizationRequest {
    tenant_id: TenantId,
    continuity_id: ContinuityId,
    serial_work_millipoints: u16,
    retry_rate_millipoints: u16,
    average_payload_bytes: u64,
    average_cost_microunits: i64,
    dead_branch_count: u32,
    base_scenario: WhatIfScenario,
}

pub(super) async fn recommend_optimizations(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Json(body): Json<OptimizationRequest>,
) -> Result<Json<Vec<OptimizationRecommendation>>, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    if body.serial_work_millipoints > 1_000
        || body.retry_rate_millipoints > 1_000
        || body.average_cost_microunits < 0
        || body.base_scenario.tenant_id != tenant_id
        || body.base_scenario.source.continuity_id != body.continuity_id
        || !body.base_scenario.virtual_time
        || body.base_scenario.effect_mode
            != orch8_types::continuity_advanced::ForkEffectMode::Blocked
    {
        return Err(ApiError::InvalidArgument(
            "optimization evidence must be bounded and use an effect-free virtual-time scenario"
                .into(),
        ));
    }
    let (execution, instance) = continuity_instance(&state, &tenant_id, body.continuity_id).await?;
    let sequence = state
        .storage
        .get_sequence(instance.sequence_id)
        .await
        .map_err(|error| ApiError::from_storage(error, "optimization sequence"))?
        .ok_or_else(|| ApiError::NotFound("optimization sequence".into()))?;
    let invariants = async {
        state
            .storage
            .invariants()?
            .list_workflow_invariants(&tenant_id, sequence.id, sequence.version, 10_000)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "optimization invariants"))?;
    let mut recommendations = orch8_engine::continuity_advanced::recommend_optimizations(
        orch8_engine::continuity_advanced::WorkflowAggregate {
            serial_work_millipoints: body.serial_work_millipoints,
            retry_rate_millipoints: body.retry_rate_millipoints,
            average_payload_bytes: body.average_payload_bytes,
            average_cost_microunits: body.average_cost_microunits,
            dead_branch_count: body.dead_branch_count,
        },
        &body.base_scenario,
    );
    recommendations.retain(|recommendation| {
        invariants.is_empty()
            || !matches!(
                recommendation.kind.as_str(),
                "parallelization" | "dead_branch"
            )
    });
    for recommendation in &recommendations {
        append_provenance_boundary(
            &state,
            &execution,
            "optimization_recommended",
            "evidence-backed optimization recommendation recorded",
            recommendation,
        )
        .await?;
    }
    Ok(Json(recommendations))
}

#[derive(Debug, Deserialize)]
pub(super) struct AcceptOptimizationRequest {
    tenant_id: TenantId,
    continuity_id: ContinuityId,
    recommendation: OptimizationRecommendation,
}

#[derive(Debug, Serialize)]
pub(super) struct AcceptedOptimization {
    recommendation_id: RecommendationId,
    draft_sequence: orch8_types::sequence::SequenceDefinition,
    release: WorkflowRelease,
}

#[allow(clippy::too_many_lines)] // authenticity, policy re-check, idempotent draft, release, and audit
pub(super) async fn accept_optimization(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<RecommendationId>,
    Json(body): Json<AcceptOptimizationRequest>,
) -> Result<Json<AcceptedOptimization>, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    if body.recommendation.id != id
        || body.recommendation.what_if.tenant_id != tenant_id
        || body.recommendation.what_if.source.continuity_id != body.continuity_id
        || !body.recommendation.what_if.virtual_time
        || body.recommendation.what_if.effect_mode
            != orch8_types::continuity_advanced::ForkEffectMode::Blocked
    {
        return Err(ApiError::InvalidArgument(
            "recommendation identity or effect-free scenario boundary is invalid".into(),
        ));
    }
    let (execution, instance) = continuity_instance(&state, &tenant_id, body.continuity_id).await?;
    let encoded = serde_json::to_vec(&body.recommendation)
        .map_err(|error| ApiError::Internal(error.to_string()))?;
    let recommendation_sha256 = hex_sha256(&encoded);
    let provenance = async {
        state
            .storage
            .continuity()?
            .list_provenance(&tenant_id, body.continuity_id, 10_000)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "optimization provenance"))?;
    if !provenance.iter().any(|entry| {
        entry.kind == "optimization_recommended" && entry.payload_sha256 == recommendation_sha256
    }) {
        return Err(ApiError::Conflict(
            "recommendation was not issued for this execution or was modified".into(),
        ));
    }
    let source = state
        .storage
        .get_sequence(instance.sequence_id)
        .await
        .map_err(|error| ApiError::from_storage(error, "optimization source sequence"))?
        .ok_or_else(|| ApiError::NotFound("optimization source sequence".into()))?;
    let invariants = async {
        state
            .storage
            .invariants()?
            .list_workflow_invariants(&tenant_id, source.id, source.version, 10_000)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "optimization invariants"))?;
    if !invariants.is_empty()
        && matches!(
            body.recommendation.kind.as_str(),
            "parallelization" | "dead_branch"
        )
    {
        return Err(ApiError::Conflict(
            "recommendation is suppressed by active workflow invariants".into(),
        ));
    }

    let deterministic_id = id.into_uuid();
    let draft_id = SequenceId::from_uuid(deterministic_id);
    let draft_sequence = if let Some(existing) = state
        .storage
        .get_sequence(draft_id)
        .await
        .map_err(|error| ApiError::from_storage(error, "optimization draft"))?
    {
        if existing.tenant_id != tenant_id
            || existing.name != source.name
            || existing.namespace != source.namespace
        {
            return Err(ApiError::Conflict(
                "recommendation id is already bound to another draft".into(),
            ));
        }
        existing
    } else {
        let next_version = state
            .storage
            .list_sequence_versions(&tenant_id, &source.namespace, &source.name)
            .await
            .map_err(|error| ApiError::from_storage(error, "sequence versions"))?
            .into_iter()
            .map(|sequence| sequence.version)
            .max()
            .unwrap_or(source.version)
            .saturating_add(1);
        let mut draft = source.clone();
        draft.id = draft_id;
        draft.version = next_version;
        draft.status = SequenceStatus::Draft;
        draft.deprecated = false;
        // See the `release.created_at` truncation below for why this must
        // match Postgres's TIMESTAMPTZ precision, not chrono's native one.
        draft.created_at = Utc::now().trunc_subsecs(6);
        match state.storage.create_sequence(&draft).await {
            Ok(()) => draft,
            Err(create_error) => {
                let existing = state
                    .storage
                    .get_sequence(draft_id)
                    .await
                    .map_err(|error| ApiError::from_storage(error, "optimization draft"))?;
                match existing {
                    Some(existing)
                        if existing.tenant_id == tenant_id
                            && existing.name == source.name
                            && existing.namespace == source.namespace =>
                    {
                        existing
                    }
                    _ => {
                        return Err(ApiError::from_storage(create_error, "optimization draft"));
                    }
                }
            }
        }
    };
    let (release, release_created) = if let Some(existing) = state
        .storage
        .get_release(deterministic_id)
        .await
        .map_err(|error| ApiError::from_storage(error, "optimization release"))?
    {
        (existing, false)
    } else {
        // Truncated to microseconds: Postgres TIMESTAMPTZ can't store finer
        // precision than that, so a later idempotent call that re-fetches
        // this release from storage must see byte-identical timestamps here
        // — otherwise its accepted_sha256 (below) diverges from this call's
        // and the provenance-dedup check spuriously appends a duplicate
        // "optimization_accepted" entry.
        let now = Utc::now().trunc_subsecs(6);
        let release = WorkflowRelease {
            target: None,
            id: deterministic_id,
            tenant_id: tenant_id.clone(),
            namespace: source.namespace.clone(),
            sequence_name: source.name.clone(),
            baseline_sequence_id: source.id,
            baseline_version: source.version,
            candidate_sequence_id: draft_sequence.id,
            candidate_version: draft_sequence.version,
            state: ReleaseState::Draft,
            canary_percent: 0,
            gates: Vec::new(),
            in_flight_policy: InFlightPolicy::Pin,
            validation_summary: Some(serde_json::json!({
                "optimization_recommendation_id": id,
                "kind": body.recommendation.kind,
                "evidence": body.recommendation.evidence,
                "what_if_scenario_id": body.recommendation.what_if.id,
                "requires_operator_edit": true,
            })),
            canary_started_at: None,
            created_at: now,
            updated_at: now,
        };
        if let Err(create_error) = state.storage.create_release(&release).await {
            let existing = state
                .storage
                .get_release(deterministic_id)
                .await
                .map_err(|error| ApiError::from_storage(error, "optimization release"))?;
            if let Some(existing) = existing {
                (existing, false)
            } else {
                return Err(ApiError::from_storage(create_error, "optimization release"));
            }
        } else {
            (release, true)
        }
    };
    if release.tenant_id != tenant_id
        || release.baseline_sequence_id != source.id
        || release.candidate_sequence_id != draft_sequence.id
    {
        return Err(ApiError::Conflict(
            "recommendation id is already bound to another release".into(),
        ));
    }
    if release_created {
        state
            .storage
            .record_release_decision(&ReleaseDecision {
                id: uuid::Uuid::now_v7(),
                release_id: release.id,
                from_state: ReleaseState::Draft,
                to_state: ReleaseState::Draft,
                actor: "optimization_advisor".into(),
                reason: format!("draft created from recommendation {id}"),
                decided_at: release.created_at,
            })
            .await
            .map_err(|error| ApiError::from_storage(error, "optimization decision"))?;
    }
    let accepted = AcceptedOptimization {
        recommendation_id: id,
        draft_sequence,
        release,
    };
    let accepted_sha256 = hex_sha256(
        &serde_json::to_vec(&accepted).map_err(|error| ApiError::Internal(error.to_string()))?,
    );
    if !provenance.iter().any(|entry| {
        entry.kind == "optimization_accepted" && entry.payload_sha256 == accepted_sha256
    }) {
        append_provenance_boundary(
            &state,
            &execution,
            "optimization_accepted",
            "optimization converted to draft release candidate",
            &accepted,
        )
        .await?;
    }
    Ok(Json(accepted))
}

#[derive(Debug, Deserialize)]
pub(super) struct EvaluationGateRequest {
    baseline_scores: Vec<i64>,
    candidate_scores: Vec<i64>,
    minimum_samples: usize,
    maximum_regression_millipoints: i64,
}

#[derive(Debug, Serialize)]
pub(super) struct EvaluationGateResponse {
    status: orch8_types::continuity_advanced::EvidenceStatus,
}

pub(super) async fn evaluate_gate(
    Json(body): Json<EvaluationGateRequest>,
) -> Result<Json<EvaluationGateResponse>, ApiError> {
    if body.baseline_scores.len() > 100_000 || body.candidate_scores.len() > 100_000 {
        return Err(ApiError::PayloadTooLarge(
            "evaluation samples exceed 100000 values".into(),
        ));
    }
    Ok(Json(EvaluationGateResponse {
        status: orch8_engine::continuity_advanced::evaluation_gate(
            &body.baseline_scores,
            &body.candidate_scores,
            body.minimum_samples,
            body.maximum_regression_millipoints,
        ),
    }))
}

#[derive(Debug, Deserialize)]
pub(super) struct StoredEvaluationGateRequest {
    tenant_id: TenantId,
    baseline_continuity_id: ContinuityId,
    candidate_continuity_id: ContinuityId,
    evaluator: String,
    #[serde(default)]
    scope: EvaluationScope,
    minimum_samples: u64,
    maximum_regression_millipoints: i64,
}

pub(super) async fn evaluate_stored_gate(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Json(body): Json<StoredEvaluationGateRequest>,
) -> Result<Json<orch8_types::continuity_advanced::EvaluationGateEvidence>, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    if body.evaluator.is_empty()
        || body.evaluator.len() > 128
        || body.minimum_samples == 0
        || body.maximum_regression_millipoints < 0
    {
        return Err(ApiError::InvalidArgument(
            "stored evaluation gate requires a bounded evaluator, positive samples, and non-negative regression allowance".into(),
        ));
    }
    validate_evaluation_scope(&body.scope)?;
    let baseline_execution = async {
        state
            .storage
            .continuity()?
            .get_continuity_execution(&tenant_id, body.baseline_continuity_id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "baseline continuity execution"))?
    .ok_or_else(|| ApiError::NotFound("baseline continuity execution".into()))?;
    let candidate_execution = async {
        state
            .storage
            .continuity()?
            .get_continuity_execution(&tenant_id, body.candidate_continuity_id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "candidate continuity execution"))?
    .ok_or_else(|| ApiError::NotFound("candidate continuity execution".into()))?;
    let (baseline, candidate) = tokio::try_join!(
        async {
            state
                .storage
                .evaluation()?
                .list_evaluation_scores(&tenant_id, baseline_execution.continuity_id, 10_000)
                .await
        },
        async {
            state
                .storage
                .evaluation()?
                .list_evaluation_scores(&tenant_id, candidate_execution.continuity_id, 10_000)
                .await
        },
    )
    .map_err(|error| ApiError::from_storage(error, "evaluation scores"))?;
    let select = |scores: Vec<EvaluationScore>| {
        scores
            .into_iter()
            .filter(|score| score.evaluator == body.evaluator && score.scope == body.scope)
            .collect::<Vec<_>>()
    };
    let report = orch8_engine::continuity_advanced::evaluation_gate_from_evidence(
        &select(baseline),
        &select(candidate),
        body.minimum_samples,
        body.maximum_regression_millipoints,
    );
    append_provenance_boundary(
        &state,
        &candidate_execution,
        "evaluation_gate",
        "stored evaluation gate recorded",
        &report,
    )
    .await?;
    Ok(Json(report))
}

#[derive(Debug, Deserialize)]
pub(super) struct ResidencyRequest {
    tenant_id: TenantId,
    continuity_id: ContinuityId,
    classification: DataClassification,
    operation: String,
    destination_runtime_id: RuntimeId,
    #[serde(default)]
    allowed_regions: std::collections::BTreeSet<String>,
}

pub(super) const RESIDENCY_OPERATIONS: &[&str] = &[
    "artifact_creation",
    "capsule_transfer",
    "handler_dispatch",
    "logging",
    "telemetry",
    "backup_export",
    "retry",
    "fallback",
    "fork",
    "migration",
    "operator_override",
    "device_delegation",
    "federation",
];

pub(super) async fn evaluate_residency(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Json(body): Json<ResidencyRequest>,
) -> Result<Json<ResidencyEvidence>, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    if !RESIDENCY_OPERATIONS.contains(&body.operation.as_str()) || body.allowed_regions.len() > 256
    {
        return Err(ApiError::InvalidArgument(
            "residency operation or allowed-region policy is invalid".into(),
        ));
    }
    let execution = async {
        state
            .storage
            .continuity()?
            .get_continuity_execution(&tenant_id, body.continuity_id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "continuity execution"))?
    .ok_or_else(|| ApiError::NotFound("continuity execution".into()))?;
    let report = residency_report(
        &state,
        &execution,
        body.classification,
        body.operation,
        body.destination_runtime_id,
        &body.allowed_regions,
    )
    .await?;
    append_provenance_boundary(
        &state,
        &execution,
        "residency_evaluated",
        "runtime-derived residency evidence recorded",
        &report,
    )
    .await?;
    Ok(Json(report))
}

pub(super) async fn residency_report(
    state: &AppState,
    execution: &ContinuityExecution,
    classification: DataClassification,
    operation: String,
    destination_runtime_id: RuntimeId,
    allowed_regions: &std::collections::BTreeSet<String>,
) -> Result<ResidencyEvidence, ApiError> {
    let residency_now = Utc::now();
    let source_capability = async {
        state
            .storage
            .continuity()?
            .get_runtime_capability(
                &execution.tenant_id,
                execution.owner_runtime_id,
                residency_now,
            )
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "runtime capabilities"))?;
    let destination_capability = async {
        state
            .storage
            .continuity()?
            .get_runtime_capability(&execution.tenant_id, destination_runtime_id, residency_now)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "runtime capabilities"))?;
    let source = source_capability.as_ref();
    let destination = destination_capability.as_ref();
    let single_region = |capability: Option<&RuntimeCapabilities>| {
        capability.and_then(|capability| {
            (capability.regions.len() == 1).then(|| capability.regions[0].clone())
        })
    };
    Ok(orch8_engine::continuity_advanced::evaluate_residency(
        classification,
        operation,
        single_region(source),
        single_region(destination),
        allowed_regions,
        destination.map(|capability| capability.trust),
    ))
}

#[derive(Debug, Deserialize)]
pub(super) struct MinimizeDisclosureRequest {
    classification: DataClassification,
    payload: serde_json::Value,
    #[serde(default)]
    allowed_top_level_fields: std::collections::BTreeSet<String>,
}

pub(super) async fn minimize_disclosure(
    Json(body): Json<MinimizeDisclosureRequest>,
) -> Result<Json<orch8_types::continuity_advanced::DisclosureResult>, ApiError> {
    if matches!(
        body.classification,
        DataClassification::Confidential | DataClassification::Restricted
    ) {
        return Err(ApiError::InvalidArgument(
            "confidential and restricted payloads must be minimized on the trusted runtime; upload only an approved summary, hash, attestation, or encrypted artifact reference".into(),
        ));
    }
    if body.allowed_top_level_fields.len() > 256 {
        return Err(ApiError::PayloadTooLarge(
            "disclosure allowlist exceeds 256 fields".into(),
        ));
    }
    Ok(Json(
        orch8_engine::continuity_advanced::minimize_disclosure(
            &body.payload,
            &body.allowed_top_level_fields,
            body.classification,
        ),
    ))
}

#[derive(Deserialize, utoipa::ToSchema)]
pub(crate) struct VerifyFederationRequest {
    pub(crate) tenant_id: TenantId,
    pub(crate) envelope: FederationEnvelope,
    pub(crate) payload_base64: String,
}

#[derive(Debug, Serialize)]
pub(crate) struct VerifyFederationResponse {
    pub(crate) valid: bool,
}

#[derive(Debug, Deserialize)]
pub(super) struct SignFederationRequest {
    tenant_id: TenantId,
    peer_id: FederationPeerId,
    continuity_id: ContinuityId,
    destination_runtime_id: RuntimeId,
    payload_base64: String,
    ttl_seconds: u32,
}

#[derive(Debug, Serialize)]
pub(super) struct SignFederationResponse {
    envelope: FederationEnvelope,
    payload_base64: String,
}

pub(super) async fn sign_federation(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Json(body): Json<SignFederationRequest>,
) -> Result<Json<SignFederationResponse>, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    let crypto = state.continuity_crypto.as_ref().ok_or_else(|| {
        ApiError::Conflict(
            "federation signing is disabled without a configured engine encryption key".into(),
        )
    })?;
    if !(1..=300).contains(&body.ttl_seconds) {
        return Err(ApiError::InvalidArgument(
            "federation ttl_seconds must be between 1 and 300".into(),
        ));
    }
    if body.payload_base64.len() > 16 * 1024 * 1024 {
        return Err(ApiError::PayloadTooLarge(
            "federation payload exceeds the encoded 16 MiB limit".into(),
        ));
    }
    let payload = BASE64
        .decode(&body.payload_base64)
        .map_err(|_| ApiError::InvalidArgument("payload_base64 is invalid".into()))?;
    let execution = async {
        state
            .storage
            .continuity()?
            .get_continuity_execution(&tenant_id, body.continuity_id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "federation execution"))?
    .ok_or_else(|| ApiError::NotFound("federation execution".into()))?;
    let destination_exists = async {
        state
            .storage
            .continuity()?
            .get_runtime_capability(&tenant_id, body.destination_runtime_id, Utc::now())
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "runtime capabilities"))?
    .is_some_and(|runtime| !runtime.draining);
    if !destination_exists {
        return Err(ApiError::Conflict(
            "destination runtime is unavailable or draining".into(),
        ));
    }
    let issued_at = Utc::now();
    let envelope = orch8_engine::continuity_advanced::sign_federation_envelope(
        &crypto.signing_key,
        orch8_engine::continuity_advanced::FederationSigningRequest {
            peer_id: body.peer_id,
            tenant_id,
            continuity_id: body.continuity_id,
            epoch: execution.epoch,
            destination_runtime_id: body.destination_runtime_id,
            payload: &payload,
            issued_at,
            expires_at: issued_at + Duration::seconds(i64::from(body.ttl_seconds)),
        },
    );
    append_provenance_boundary(
        &state,
        &execution,
        "federation_signed",
        "outbound federation envelope signed",
        &envelope,
    )
    .await?;
    Ok(Json(SignFederationResponse {
        envelope,
        payload_base64: body.payload_base64,
    }))
}

#[derive(Serialize, utoipa::ToSchema)]
pub(crate) struct FederationInspection {
    pub(crate) tenant_id: TenantId,
    pub(crate) message_id: orch8_types::continuity_advanced::FederationMessageId,
    pub(crate) peer_id: FederationPeerId,
    pub(crate) continuity_id: ContinuityId,
    pub(crate) epoch: ExecutionEpoch,
    pub(crate) destination_runtime_id: RuntimeId,
    pub(crate) payload_sha256: String,
    pub(crate) envelope_sha256: String,
    pub(crate) inspected_at: chrono::DateTime<Utc>,
}

/// Check a supplied envelope against the configured peer and execution epoch without recording acceptance.
#[utoipa::path(
    post,
    path = "/continuity/federation/inspect",
    tag = "continuity",
    request_body = VerifyFederationRequest,
    responses(
        (status = 200, description = "Peer, signature, payload and current epoch matched", body = FederationInspection),
        (status = 404, description = "Envelope or continuity execution not found"),
        (status = 409, description = "The configured peer, epoch or cryptographic verification rejected the envelope")
    )
)]
pub(crate) async fn inspect_federation(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Json(body): Json<VerifyFederationRequest>,
) -> Result<Json<FederationInspection>, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    let (_, envelope_sha256, inspected_at) =
        inspect_federation_input(&state, &tenant_id, &body).await?;
    let envelope = body.envelope;
    Ok(Json(FederationInspection {
        tenant_id,
        message_id: envelope.id,
        peer_id: envelope.peer_id,
        continuity_id: envelope.continuity_id,
        epoch: envelope.epoch,
        destination_runtime_id: envelope.destination_runtime_id,
        payload_sha256: envelope.payload_sha256,
        envelope_sha256,
        inspected_at,
    }))
}

pub(super) async fn inspect_federation_input(
    state: &AppState,
    tenant_id: &TenantId,
    body: &VerifyFederationRequest,
) -> Result<(ContinuityExecution, String, chrono::DateTime<Utc>), ApiError> {
    if &body.envelope.tenant_id != tenant_id {
        return Err(ApiError::NotFound("federation envelope".into()));
    }
    if body.payload_base64.len() > 16 * 1024 * 1024 {
        return Err(ApiError::PayloadTooLarge(
            "federation payload exceeds the encoded 16 MiB limit".into(),
        ));
    }
    let payload = BASE64
        .decode(&body.payload_base64)
        .map_err(|_| ApiError::InvalidArgument("payload_base64 is invalid".into()))?;
    let peer = state
        .federation_peers
        .iter()
        .find(|peer| peer.id == body.envelope.peer_id)
        .ok_or_else(|| ApiError::Conflict("federation peer is not configured".into()))?;
    let execution = async {
        state
            .storage
            .continuity()?
            .get_continuity_execution(tenant_id, body.envelope.continuity_id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "federation execution"))?
    .ok_or_else(|| ApiError::NotFound("federation execution".into()))?;
    if execution.epoch != body.envelope.epoch {
        return Err(ApiError::Conflict(
            "federation envelope carries a stale execution epoch".into(),
        ));
    }
    let inspected_at = Utc::now();
    orch8_engine::continuity_advanced::verify_federation_envelope(
        peer,
        &body.envelope,
        &payload,
        inspected_at,
    )
    .map_err(|error| ApiError::Conflict(error.to_string()))?;
    let envelope_sha256 = hex_sha256(
        &serde_json::to_vec(&body.envelope)
            .map_err(|error| ApiError::Internal(error.to_string()))?,
    );
    Ok((execution, envelope_sha256, inspected_at))
}

pub(crate) async fn verify_federation(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Json(body): Json<VerifyFederationRequest>,
) -> Result<Json<VerifyFederationResponse>, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    let (execution, envelope_sha256, _) =
        inspect_federation_input(&state, &tenant_id, &body).await?;
    let accepted = async {
        state
            .storage
            .continuity()?
            .accept_federation_message(&body.envelope, &envelope_sha256, Utc::now())
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "federation receipt"))?;
    if !accepted {
        return Err(ApiError::Conflict(
            "federation envelope was already accepted".into(),
        ));
    }
    append_provenance_boundary(
        &state,
        &execution,
        "federation_received",
        "configured-peer federation envelope accepted",
        &body.envelope,
    )
    .await?;
    Ok(Json(VerifyFederationResponse { valid: true }))
}
