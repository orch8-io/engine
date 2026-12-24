use super::*;

#[derive(Debug, Deserialize)]
pub(super) struct CompensationScopeRequest {
    tenant_id: TenantId,
}

/// A request UUID is a durable intent identifier, never an authorization token.
#[derive(Debug, Deserialize, utoipa::ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct CreateCompensationRequest {
    tenant_id: TenantId,
    request_id: Option<uuid::Uuid>,
}

fn compensation_request_run_id(
    tenant_id: &TenantId,
    continuity_id: ContinuityId,
    request_id: uuid::Uuid,
) -> CompensationRunId {
    let mut digest = Sha256::new();
    digest.update(b"orch8-compensation-request-v1\0");
    digest.update((tenant_id.as_str().len() as u64).to_be_bytes());
    digest.update(tenant_id.as_str().as_bytes());
    digest.update(continuity_id.as_uuid().as_bytes());
    digest.update(request_id.as_bytes());
    let mut bytes = [0_u8; 16];
    bytes.copy_from_slice(&digest.finalize()[..16]);
    bytes[6] = (bytes[6] & 0x0f) | 0x80;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    CompensationRunId::from_uuid(uuid::Uuid::from_bytes(bytes))
}

async fn read_requested_compensation_run(
    storage: &dyn orch8_storage::StorageBackend,
    tenant_id: &TenantId,
    continuity_id: ContinuityId,
    requested_run_id: Option<CompensationRunId>,
) -> Result<Option<CompensationRunRecord>, ApiError> {
    let Some(id) = requested_run_id else {
        return Ok(None);
    };
    let run = async {
        storage
            .continuity()?
            .get_compensation_run(tenant_id, id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "compensation request"))?;
    if run.as_ref().is_some_and(|record| {
        record.id != id || record.tenant_id != *tenant_id || record.continuity_id != continuity_id
    }) {
        return Err(ApiError::Conflict(
            "compensation request record scope mismatch".into(),
        ));
    }
    Ok(run)
}

#[cfg(test)]
mod compensation_request_tests {
    use super::*;

    #[test]
    fn request_identity_is_stable_and_separates_tenant_continuity_and_intent() {
        let tenant = TenantId::new("tenant-one").unwrap();
        let other = TenantId::new("tenant-two").unwrap();
        let continuity = ContinuityId::new();
        let request = uuid::Uuid::new_v4();
        let id = compensation_request_run_id(&tenant, continuity, request);
        assert_eq!(
            id,
            compensation_request_run_id(&tenant, continuity, request)
        );
        assert_ne!(id, compensation_request_run_id(&other, continuity, request));
        assert_ne!(
            id,
            compensation_request_run_id(&tenant, ContinuityId::new(), request)
        );
        assert_ne!(
            id,
            compensation_request_run_id(&tenant, continuity, uuid::Uuid::new_v4())
        );
    }
}

async fn compensation_plan(
    state: &AppState,
    tenant_id: &TenantId,
    continuity_id: ContinuityId,
) -> Result<
    (
        ContinuityExecution,
        orch8_types::instance::TaskInstance,
        Vec<orch8_storage::CompensationEffect>,
        CompensationPlan,
    ),
    ApiError,
> {
    let (execution, instance) = continuity_instance(state, tenant_id, continuity_id).await?;
    let sequence = state
        .storage
        .get_sequence(instance.sequence_id)
        .await
        .map_err(|error| ApiError::from_storage(error, "compensation sequence"))?
        .ok_or_else(|| ApiError::NotFound("compensation sequence".into()))?;
    let (effects, outputs) = tokio::try_join!(
        async {
            state
                .storage
                .continuity()?
                .collect_compensation_effects(tenant_id, continuity_id)
                .await
        },
        state.storage.get_all_outputs(instance.id),
    )
    .map_err(|error| ApiError::from_storage(error, "compensation evidence"))?;
    let rules = orch8_engine::compensation::rules_from_sequence(&sequence);
    let mut plan =
        orch8_engine::compensation::build_compensation_plan_from_effects(&effects, &rules)
            .map_err(|error| ApiError::InvalidArgument(error.to_string()))?;
    let output_context = serde_json::Value::Object(
        outputs
            .into_iter()
            .filter(|output| !output.block_id.as_str().starts_with('_'))
            .map(|output| (output.block_id.as_str().to_owned(), output.output))
            .collect(),
    );
    for step in &mut plan.steps {
        step.params =
            orch8_engine::template::resolve(&step.params, &instance.context, &output_context)
                .map_err(|error| {
                    ApiError::InvalidArgument(format!(
                        "compensation parameters for '{}' cannot be resolved: {error}",
                        step.effect_block_id
                    ))
                })?;
    }
    Ok((execution, instance, effects, plan))
}

pub(super) async fn preview_compensation(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<ContinuityId>,
    Json(body): Json<CompensationScopeRequest>,
) -> Result<Json<CompensationPlan>, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    let (_, _, _, plan) = compensation_plan(&state, &tenant_id, id).await?;
    Ok(Json(plan))
}

/// Create or recover a tenant-scoped compensation intent.
///
/// Persist an optional UUID `request_id` before sending creation. The same
/// tenant/continuity/request identity returns its saved plan and current progress,
/// including terminal outcomes while the run record is retained. Distinct intents
/// retain active-run conflict behavior. Tenant authorization applies to every call.
#[utoipa::path(
    post, path = "/continuity/executions/{id}/compensations",
    params(("id" = uuid::Uuid, Path, description = "Continuity execution ID")),
    request_body = CreateCompensationRequest,
    responses(
        (status = 201, description = "New compensation run", body = CompensationRunRecord),
        (status = 200, description = "Persisted intent replay or recovered commit acknowledgement", body = CompensationRunRecord),
        (status = 403, description = "Tenant scope mismatch"),
        (status = 404, description = "Continuity execution not found in this tenant"),
        (status = 409, description = "Distinct active intent, no compensable effects, or unsettled admission race"),
        (status = 422, description = "Malformed UUID or unknown creation fields")
    ),
    tag = "continuity"
)]
pub(crate) async fn create_compensation_run(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<ContinuityId>,
    Json(body): Json<CreateCompensationRequest>,
) -> Result<(StatusCode, Json<CompensationRunRecord>), ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    let requested_id = body
        .request_id
        .map(|request| compensation_request_run_id(&tenant_id, id, request));
    if let Some(run) =
        read_requested_compensation_run(state.storage.as_ref(), &tenant_id, id, requested_id)
            .await?
    {
        return Ok((StatusCode::OK, Json(run)));
    }
    let run_id = requested_id.unwrap_or_else(CompensationRunId::new);
    match admit_compensation_run(&state, &tenant_id, id, run_id).await {
        Ok(run) => Ok((StatusCode::CREATED, Json(run))),
        Err(error) => {
            // A concurrent winner or lost commit acknowledgement may have
            // made this exact intent durable while planning/admission failed.
            if let Some(run) = read_requested_compensation_run(
                state.storage.as_ref(),
                &tenant_id,
                id,
                Some(run_id),
            )
            .await?
            {
                return Ok((StatusCode::OK, Json(run)));
            }
            Err(error)
        }
    }
}

async fn admit_compensation_run(
    state: &AppState,
    tenant_id: &TenantId,
    id: ContinuityId,
    run_id: CompensationRunId,
) -> Result<CompensationRunRecord, ApiError> {
    for _ in 0..8 {
        if async {
            state
                .storage
                .continuity()?
                .get_active_compensation_run(tenant_id, id)
                .await
        }
        .await
        .map_err(|error| ApiError::from_storage(error, "active compensation run"))?
        .is_some()
        {
            return Err(ApiError::Conflict(
                "this continuity execution already has an active compensation run".into(),
            ));
        }
        let (execution, instance, effects, plan) = compensation_plan(state, tenant_id, id).await?;
        if !matches!(
            execution.state,
            OwnershipState::Owned | OwnershipState::Completed | OwnershipState::Compensating
        ) {
            return Err(ApiError::Conflict(
                "compensation source is not available for admission".into(),
            ));
        }

        if plan.steps.is_empty() {
            return Err(ApiError::Conflict(
                "no committed effects have executable compensation rules".into(),
            ));
        }
        let now = Utc::now();
        let run = CompensationRunRecord {
            id: run_id,
            tenant_id: tenant_id.clone(),
            continuity_id: id,
            source_instance_id: instance.id,
            state: CompensationRunState::Planned,
            version: 0,
            steps: plan
                .steps
                .into_iter()
                .map(|plan| CompensationExecutionStep {
                    plan,
                    state: CompensationStepState::Pending,
                    attempt: 0,
                    lease_owner: None,
                    lease_expires_at: None,
                    provider_receipt_id: None,
                    error: None,
                    updated_at: now,
                })
                .collect(),
            hazards: plan.hazards.clone(),
            residual_effects: plan.hazards,
            created_at: now,
            updated_at: now,
            completed_at: None,
        };
        let created = async {
            state
                .storage
                .continuity()?
                .begin_compensation_run(orch8_storage::CompensationStart {
                    run: &run,
                    execution: &execution,
                    instance: &instance,
                    effects: &effects,
                })
                .await
        }
        .await
        .map_err(|error| match error {
            orch8_types::error::StorageError::Conflict(message) => ApiError::Conflict(message),
            error => ApiError::from_storage(error, "compensation run"),
        })?;
        if created {
            return Ok(run);
        }
    }
    Err(ApiError::Conflict(
        "compensation source kept changing; retry after it settles".into(),
    ))
}

/// Recover the active compensation run after a lost creation response.
///
/// Active states are `planned`, `running` and `awaiting_verification`. Terminal records
/// remain available by known run ID and keyed creation replay while retained.
/// This tenant-authorized lookup does not create or resume execution.
#[utoipa::path(
    get, path = "/continuity/executions/{id}/compensations/active",
    params(
        ("id" = uuid::Uuid, Path, description = "Continuity execution ID"),
        ("tenant_id" = String, Query, description = "Tenant scope; must match caller authorization")
    ),
    responses(
        (status = 200, description = "Current active compensation run", body = CompensationRunRecord),
        (status = 400, description = "Invalid tenant identifier"),
        (status = 403, description = "Tenant scope mismatch"),
        (status = 404, description = "No active compensation run in this scope")
    ),
    tag = "continuity"
)]
pub(crate) async fn get_active_compensation_run(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<ContinuityId>,
    Query(query): Query<TenantQuery>,
) -> Result<Json<CompensationRunRecord>, ApiError> {
    let tenant_id = query_tenant(&tenant_ctx, &query.tenant_id)?;
    let run = async {
        state
            .storage
            .continuity()?
            .get_active_compensation_run(&tenant_id, id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "active compensation run"))?
    .ok_or_else(|| ApiError::NotFound("active compensation run".into()))?;
    Ok(Json(run))
}

pub(super) async fn get_compensation_run(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<CompensationRunId>,
    Query(query): Query<TenantQuery>,
) -> Result<Json<CompensationRunRecord>, ApiError> {
    let tenant_id = query_tenant(&tenant_ctx, &query.tenant_id)?;
    let run = async {
        state
            .storage
            .continuity()?
            .get_compensation_run(&tenant_id, id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "compensation run"))?
    .ok_or_else(|| ApiError::NotFound("compensation run".into()))?;
    Ok(Json(run))
}

fn refresh_compensation_state(run: &mut CompensationRunRecord, now: chrono::DateTime<Utc>) {
    let has_active = run.steps.iter().any(|step| {
        matches!(
            step.state,
            CompensationStepState::Pending | CompensationStepState::Claimed
        )
    });
    let has_verification = run.steps.iter().any(|step| {
        matches!(
            step.state,
            CompensationStepState::VerificationPending | CompensationStepState::Unknown
        )
    });
    if has_active {
        run.state = CompensationRunState::Running;
    } else if has_verification {
        run.state = CompensationRunState::AwaitingVerification;
    } else {
        let has_residual = !run.residual_effects.is_empty()
            || run.steps.iter().any(|step| {
                matches!(
                    step.state,
                    CompensationStepState::Failed | CompensationStepState::Unknown
                )
            });
        run.state = if has_residual {
            CompensationRunState::CompletedWithResiduals
        } else {
            CompensationRunState::Completed
        };
        run.completed_at = Some(now);
    }
    run.updated_at = now;
}

fn advance_compensation_version(run: &mut CompensationRunRecord) -> Result<u64, ApiError> {
    let expected = run.version;
    run.version = run
        .version
        .checked_add(1)
        .filter(|version| i64::try_from(*version).is_ok())
        .ok_or_else(|| ApiError::Conflict("compensation version exhausted".into()))?;
    Ok(expected)
}

#[derive(Debug, Deserialize)]
pub(super) struct ClaimCompensationRequest {
    tenant_id: TenantId,
    worker_id: String,
    #[serde(default = "default_compensation_lease_seconds")]
    lease_seconds: u32,
}

const fn default_compensation_lease_seconds() -> u32 {
    60
}

fn expire_compensation_claim(run: &mut CompensationRunRecord, now: chrono::DateTime<Utc>) -> bool {
    let Some(expired) = run.steps.iter_mut().find(|step| {
        step.state == CompensationStepState::Claimed
            && step.lease_expires_at.is_some_and(|expiry| expiry <= now)
    }) else {
        return false;
    };
    expired.state = CompensationStepState::Unknown;
    expired.error = Some("worker lease expired after dispatch eligibility".into());
    expired.lease_owner = None;
    expired.lease_expires_at = None;
    expired.updated_at = now;
    run.residual_effects.push(format!(
        "COMPENSATION_OUTCOME_UNKNOWN:{}",
        expired.plan.effect_id
    ));
    run.residual_effects.sort();
    run.residual_effects.dedup();
    refresh_compensation_state(run, now);
    true
}

fn exhaust_compensation_retries(
    run: &mut CompensationRunRecord,
    index: usize,
    now: chrono::DateTime<Utc>,
) {
    let exhausted = &mut run.steps[index];
    exhausted.state = CompensationStepState::Failed;
    exhausted.error = Some("compensation retry limit exhausted".into());
    exhausted.updated_at = now;
    run.residual_effects.push(format!(
        "COMPENSATION_RETRIES_EXHAUSTED:{}",
        exhausted.plan.effect_id
    ));
    run.residual_effects.sort();
    run.residual_effects.dedup();
    refresh_compensation_state(run, now);
}

pub(super) async fn claim_compensation_step(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<CompensationRunId>,
    Json(body): Json<ClaimCompensationRequest>,
) -> Result<Json<CompensationExecutionStep>, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    if body.worker_id.trim().is_empty() || body.worker_id.len() > 128 {
        return Err(ApiError::InvalidArgument(
            "worker_id must contain between 1 and 128 bytes".into(),
        ));
    }
    if !(5..=3_600).contains(&body.lease_seconds) {
        return Err(ApiError::InvalidArgument(
            "lease_seconds must be between 5 and 3600".into(),
        ));
    }
    for _ in 0..8 {
        let mut run = state
            .continuity_store("compensation run")?
            .get_compensation_run(&tenant_id, id)
            .await
            .map_err(|error| ApiError::from_storage(error, "compensation run"))?
            .ok_or_else(|| ApiError::NotFound("compensation run".into()))?;
        let now = Utc::now();
        if expire_compensation_claim(&mut run, now) {
            let expected = advance_compensation_version(&mut run)?;
            if state
                .continuity_store("compensation lease")?
                .cas_compensation_run(&tenant_id, expected, &run)
                .await
                .map_err(|error| ApiError::from_storage(error, "compensation lease"))?
            {
                return Err(ApiError::Conflict(
                    "an expired compensation claim has an unknown outcome and requires verification"
                        .into(),
                ));
            }
            continue;
        }
        if run.steps.iter().any(|step| {
            matches!(
                step.state,
                CompensationStepState::Claimed
                    | CompensationStepState::VerificationPending
                    | CompensationStepState::Failed
                    | CompensationStepState::Unknown
            )
        }) {
            return Err(ApiError::Conflict(
                "the current compensation step must be settled before another can be claimed"
                    .into(),
            ));
        }
        let Some(index) = run
            .steps
            .iter()
            .position(|step| step.state == CompensationStepState::Pending)
        else {
            return Err(ApiError::Conflict(
                "compensation run has no pending step".into(),
            ));
        };
        if run.steps[index].attempt >= 10 {
            exhaust_compensation_retries(&mut run, index, now);
            let expected = advance_compensation_version(&mut run)?;
            if state
                .continuity_store("compensation retries")?
                .cas_compensation_run(&tenant_id, expected, &run)
                .await
                .map_err(|error| ApiError::from_storage(error, "compensation retries"))?
            {
                return Err(ApiError::Conflict(
                    "compensation retry limit exhausted".into(),
                ));
            }
            continue;
        }
        let claimed = &mut run.steps[index];
        claimed.state = CompensationStepState::Claimed;
        claimed.attempt = claimed.attempt.saturating_add(1);
        claimed.lease_owner = Some(body.worker_id.clone());
        claimed.lease_expires_at = Some(now + Duration::seconds(i64::from(body.lease_seconds)));
        claimed.updated_at = now;
        let response = claimed.clone();
        refresh_compensation_state(&mut run, now);
        let expected = advance_compensation_version(&mut run)?;
        if state
            .continuity_store("compensation claim")?
            .cas_compensation_run(&tenant_id, expected, &run)
            .await
            .map_err(|error| ApiError::from_storage(error, "compensation claim"))?
        {
            return Ok(Json(response));
        }
    }
    Err(ApiError::Conflict(
        "compensation claim lost repeated concurrent updates".into(),
    ))
}

async fn mark_effect_compensated(
    state: &AppState,
    tenant_id: &TenantId,
    effect_id: EffectId,
) -> Result<(), ApiError> {
    let receipt = async {
        state
            .storage
            .continuity()?
            .get_effect_receipt(tenant_id, effect_id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "effect receipt"))?
    .ok_or_else(|| ApiError::NotFound("effect receipt".into()))?;
    if receipt.state == EffectState::Compensated {
        return Ok(());
    }
    if !matches!(
        receipt.state,
        EffectState::Committed | EffectState::Verified
    ) {
        return Err(ApiError::Conflict(
            "only committed or verified effects can be marked compensated".into(),
        ));
    }
    let mut next = receipt.clone();
    next.transition(EffectState::Compensated, Utc::now())
        .map_err(|error| ApiError::Conflict(error.to_string()))?;
    if !async {
        state
            .storage
            .continuity()?
            .cas_effect_receipt(tenant_id, effect_id, receipt.state, &next)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "effect receipt"))?
    {
        let current = async {
            state
                .storage
                .continuity()?
                .get_effect_receipt(tenant_id, effect_id)
                .await
        }
        .await
        .map_err(|error| ApiError::from_storage(error, "effect receipt"))?;
        if !current.is_some_and(|value| value.state == EffectState::Compensated) {
            return Err(ApiError::Conflict(
                "effect receipt changed concurrently".into(),
            ));
        }
    }
    Ok(())
}

#[derive(Debug, Deserialize)]
pub(super) struct CompleteCompensationRequest {
    tenant_id: TenantId,
    worker_id: String,
    #[serde(alias = "provider_receipt_id")]
    provider_receipt: Option<String>,
}

pub(super) async fn complete_compensation_step(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path((id, effect_id)): Path<(CompensationRunId, EffectId)>,
    Json(body): Json<CompleteCompensationRequest>,
) -> Result<Json<CompensationRunRecord>, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    if body
        .provider_receipt
        .as_ref()
        .is_some_and(|value| value.len() > 512)
    {
        return Err(ApiError::PayloadTooLarge(
            "provider_receipt_id exceeds 512 bytes".into(),
        ));
    }
    let mut run = async {
        state
            .storage
            .continuity()?
            .get_compensation_run(&tenant_id, id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "compensation run"))?
    .ok_or_else(|| ApiError::NotFound("compensation run".into()))?;
    let step = run
        .steps
        .iter_mut()
        .find(|step| step.plan.effect_id == effect_id)
        .ok_or_else(|| ApiError::NotFound("compensation step".into()))?;
    if step.state != CompensationStepState::Claimed
        || step.lease_owner.as_deref() != Some(body.worker_id.as_str())
        || step
            .lease_expires_at
            .is_none_or(|expiry| expiry <= Utc::now())
    {
        return Err(ApiError::Conflict(
            "compensation step is not actively claimed by this worker".into(),
        ));
    }
    if step.plan.verification
        == orch8_types::sequence::CompensationVerificationPolicy::ProviderReceipt
        && body.provider_receipt.is_none()
    {
        return Err(ApiError::InvalidArgument(
            "this compensation requires a provider receipt".into(),
        ));
    }
    let manual =
        step.plan.verification == orch8_types::sequence::CompensationVerificationPolicy::Manual;
    if !manual {
        mark_effect_compensated(&state, &tenant_id, effect_id).await?;
    }
    let now = Utc::now();
    step.state = if manual {
        CompensationStepState::VerificationPending
    } else {
        CompensationStepState::Succeeded
    };
    step.provider_receipt_id = body.provider_receipt;
    step.lease_owner = None;
    step.lease_expires_at = None;
    step.error = None;
    step.updated_at = now;
    refresh_compensation_state(&mut run, now);
    let expected = advance_compensation_version(&mut run)?;
    if !async {
        state
            .storage
            .continuity()?
            .cas_compensation_run(&tenant_id, expected, &run)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "compensation completion"))?
    {
        return Err(ApiError::Conflict(
            "compensation completion changed concurrently".into(),
        ));
    }
    Ok(Json(run))
}

#[derive(Debug, Deserialize)]
pub(super) struct FailCompensationRequest {
    tenant_id: TenantId,
    worker_id: String,
    error: String,
    #[serde(default)]
    outcome_uncertain: bool,
    #[serde(default)]
    retryable: bool,
}

pub(super) async fn fail_compensation_step(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path((id, effect_id)): Path<(CompensationRunId, EffectId)>,
    Json(body): Json<FailCompensationRequest>,
) -> Result<Json<CompensationRunRecord>, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    if body.error.trim().is_empty() || body.error.len() > 2_048 {
        return Err(ApiError::InvalidArgument(
            "error must contain between 1 and 2048 bytes".into(),
        ));
    }
    if body.outcome_uncertain && body.retryable {
        return Err(ApiError::InvalidArgument(
            "an outcome-uncertain compensation cannot be retried automatically".into(),
        ));
    }
    let mut run = async {
        state
            .storage
            .continuity()?
            .get_compensation_run(&tenant_id, id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "compensation run"))?
    .ok_or_else(|| ApiError::NotFound("compensation run".into()))?;
    let step = run
        .steps
        .iter_mut()
        .find(|step| step.plan.effect_id == effect_id)
        .ok_or_else(|| ApiError::NotFound("compensation step".into()))?;
    if step.state != CompensationStepState::Claimed
        || step.lease_owner.as_deref() != Some(body.worker_id.as_str())
    {
        return Err(ApiError::Conflict(
            "compensation step is not claimed by this worker".into(),
        ));
    }
    let now = Utc::now();
    step.state = if body.outcome_uncertain {
        CompensationStepState::Unknown
    } else if body.retryable {
        CompensationStepState::Pending
    } else {
        CompensationStepState::Failed
    };
    step.error = Some(body.error);
    step.lease_owner = None;
    step.lease_expires_at = None;
    step.updated_at = now;
    if !body.retryable {
        run.residual_effects.push(format!(
            "COMPENSATION_{}:{}",
            if body.outcome_uncertain {
                "UNKNOWN"
            } else {
                "FAILED"
            },
            effect_id
        ));
    }
    run.residual_effects.sort();
    run.residual_effects.dedup();
    refresh_compensation_state(&mut run, now);
    let expected = advance_compensation_version(&mut run)?;
    if !async {
        state
            .storage
            .continuity()?
            .cas_compensation_run(&tenant_id, expected, &run)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "compensation failure"))?
    {
        return Err(ApiError::Conflict(
            "compensation failure changed concurrently".into(),
        ));
    }
    Ok(Json(run))
}

#[derive(Debug, Deserialize)]
pub(super) struct VerifyCompensationRequest {
    tenant_id: TenantId,
    approved: bool,
    evidence: String,
}

pub(super) async fn verify_compensation_step(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path((id, effect_id)): Path<(CompensationRunId, EffectId)>,
    Json(body): Json<VerifyCompensationRequest>,
) -> Result<Json<CompensationRunRecord>, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    if body.evidence.trim().is_empty() || body.evidence.len() > 2_048 {
        return Err(ApiError::InvalidArgument(
            "evidence must contain between 1 and 2048 bytes".into(),
        ));
    }
    let mut run = async {
        state
            .storage
            .continuity()?
            .get_compensation_run(&tenant_id, id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "compensation run"))?
    .ok_or_else(|| ApiError::NotFound("compensation run".into()))?;
    let step = run
        .steps
        .iter_mut()
        .find(|step| step.plan.effect_id == effect_id)
        .ok_or_else(|| ApiError::NotFound("compensation step".into()))?;
    if !matches!(
        step.state,
        CompensationStepState::VerificationPending | CompensationStepState::Unknown
    ) {
        return Err(ApiError::Conflict(
            "compensation step is not awaiting verification".into(),
        ));
    }
    if body.approved {
        mark_effect_compensated(&state, &tenant_id, effect_id).await?;
    }
    let now = Utc::now();
    step.state = if body.approved {
        CompensationStepState::Verified
    } else {
        CompensationStepState::Failed
    };
    step.error = if body.approved {
        None
    } else {
        Some(body.evidence)
    };
    if body.approved {
        run.residual_effects
            .retain(|residual| !residual.ends_with(&format!(":{effect_id}")));
    } else {
        run.residual_effects
            .push(format!("COMPENSATION_REJECTED:{effect_id}"));
    }
    run.residual_effects.sort();
    run.residual_effects.dedup();
    refresh_compensation_state(&mut run, now);
    let expected = advance_compensation_version(&mut run)?;
    if !async {
        state
            .storage
            .continuity()?
            .cas_compensation_run(&tenant_id, expected, &run)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "compensation verification"))?
    {
        return Err(ApiError::Conflict(
            "compensation verification changed concurrently".into(),
        ));
    }
    Ok(Json(run))
}
