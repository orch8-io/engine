use super::*;

#[derive(Debug, Deserialize)]
pub(super) struct MigrationPlanRequest {
    tenant_id: TenantId,
    continuity_id: ContinuityId,
    to_sequence_id: SequenceId,
    to_version: i32,
    #[serde(default)]
    transforms: Vec<StateTransform>,
    rollback_retention_seconds: Option<u32>,
}

pub(super) struct MigrationValidationInput<'a> {
    tenant_id: &'a TenantId,
    continuity_id: ContinuityId,
    epoch: ExecutionEpoch,
    instance: &'a orch8_types::instance::TaskInstance,
    checkpoint: &'a orch8_types::checkpoint::Checkpoint,
    source: &'a orch8_types::sequence::SequenceDefinition,
    target: &'a orch8_types::sequence::SequenceDefinition,
    completed: &'a [orch8_types::output::BlockOutput],
    transforms: &'a [StateTransform],
}

async fn validate_migration_history(
    state: &AppState,
    input: MigrationValidationInput<'_>,
) -> Result<bool, ApiError> {
    let initial_outputs = input
        .completed
        .iter()
        .filter(|output| output.created_at <= input.checkpoint.created_at)
        .filter(|output| is_real_output_row(output))
        .map(|output| (output.block_id.as_str().to_owned(), output.output.clone()))
        .collect::<std::collections::BTreeMap<_, _>>();
    let recorded_outputs = input
        .completed
        .iter()
        .filter(|output| is_real_output_row(output))
        .map(|output| (output.block_id.as_str().to_owned(), output.output.clone()))
        .collect::<std::collections::HashMap<_, _>>();
    let source_input = input
        .checkpoint
        .checkpoint_data
        .get("context_snapshot")
        .cloned()
        .unwrap_or_else(|| input.instance.context.data.clone());
    let transformed = orch8_engine::continuity_advanced::apply_state_transforms(
        &input.checkpoint.checkpoint_data,
        input.transforms,
    )
    .map_err(|error| ApiError::InvalidArgument(error.to_string()))?;
    let target_input = transformed
        .get("context_snapshot")
        .cloned()
        .unwrap_or_else(|| source_input.clone());
    let case = |name: &str,
                sequence: &orch8_types::sequence::SequenceDefinition,
                input_value,
                initial| orch8_types::contract::ContractCase {
        name: name.into(),
        description: Some("server-derived historical migration validation".into()),
        input: input_value,
        initial_outputs: initial,
        config: Some(input.instance.context.config.clone()),
        mocks: scenario_mocks(sequence, &recorded_outputs),
        signals: Vec::new(),
        expect: orch8_types::contract::Expectations::default(),
        max_logical_duration_ms: Some(86_400_000),
        max_ticks: Some(5_000),
    };
    let baseline_case = case(
        "migration-baseline",
        input.source,
        source_input,
        initial_outputs.clone(),
    );
    let candidate_case = case(
        "migration-candidate",
        input.target,
        target_input,
        initial_outputs,
    );
    let options = orch8::contract::RunOptions::default();
    let (baseline_report, candidate_report) = tokio::try_join!(
        orch8::contract::run_case(
            input.source,
            orch8_types::contract::UnmockedHandlerPolicy::Fail,
            &baseline_case,
            &options,
        ),
        orch8::contract::run_case(
            input.target,
            orch8_types::contract::UnmockedHandlerPolicy::Fail,
            &candidate_case,
            &options,
        ),
    )
    .map_err(|error| ApiError::Internal(format!("migration validation failed: {error}")))?;
    let (source_invariants, target_invariants) = tokio::try_join!(
        async {
            state
                .storage
                .invariants()?
                .list_workflow_invariants(
                    input.tenant_id,
                    input.source.id,
                    input.source.version,
                    10_000,
                )
                .await
        },
        async {
            state
                .storage
                .invariants()?
                .list_workflow_invariants(
                    input.tenant_id,
                    input.target.id,
                    input.target.version,
                    10_000,
                )
                .await
        },
    )
    .map_err(|error| ApiError::from_storage(error, "migration invariants"))?;
    let invariant_passed =
        source_invariants
            .into_iter()
            .chain(target_invariants)
            .all(|invariant| {
                let report = if invariant.sequence_id == input.source.id {
                    &baseline_report
                } else {
                    &candidate_report
                };
                evaluate_what_if_invariants(
                    vec![invariant],
                    input.continuity_id,
                    input.epoch,
                    report,
                    &recorded_outputs,
                )
                .first()
                .is_some_and(|outcome| {
                    outcome.status == orch8_types::continuity_advanced::EvidenceStatus::Pass
                })
            });
    let replay_passed = baseline_report.final_state == candidate_report.final_state
        && baseline_report.executed_blocks == candidate_report.executed_blocks
        && !matches!(
            candidate_report.final_state.as_str(),
            "failed" | "cancelled"
        )
        && !candidate_report.failures.iter().any(|failure| {
            failure.contains("without a mock") || failure.contains("no recorded output")
        });
    Ok(replay_passed && invariant_passed)
}

#[allow(clippy::too_many_lines)] // planning is a fail-closed sequence of durable evidence checks
pub(super) async fn plan_live_migration(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Json(body): Json<MigrationPlanRequest>,
) -> Result<Json<LiveMigrationPlan>, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    let (execution, instance) = continuity_instance(&state, &tenant_id, body.continuity_id).await?;
    if !matches!(
        instance.state,
        orch8_types::instance::InstanceState::Waiting
            | orch8_types::instance::InstanceState::Paused
    ) {
        return Err(ApiError::Conflict(
            "migration planning requires a paused or durably waiting instance".into(),
        ));
    }
    let source_checkpoint = async {
        state
            .storage
            .resources()?
            .get_latest_checkpoint(instance.id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "migration checkpoint"))?
    .ok_or_else(|| ApiError::Conflict("migration requires a durable checkpoint".into()))?;
    let source = state
        .storage
        .get_sequence(instance.sequence_id)
        .await
        .map_err(|error| ApiError::from_storage(error, "source sequence"))?
        .ok_or_else(|| ApiError::NotFound("source sequence".into()))?;
    let target = state
        .storage
        .get_sequence(body.to_sequence_id)
        .await
        .map_err(|error| ApiError::from_storage(error, "target sequence"))?
        .ok_or_else(|| ApiError::NotFound("target sequence".into()))?;
    if target.tenant_id != tenant_id || target.version != body.to_version {
        return Err(ApiError::NotFound("target sequence".into()));
    }
    let semantic_diff = orch8_engine::release_diff::semantic_diff(&source, &target);
    let mut finding_codes: Vec<String> = semantic_diff
        .entries
        .iter()
        .map(|entry| {
            let category = entry.category.to_ascii_uppercase();
            match entry.severity {
                orch8_types::release::DiffSeverity::Incompatible => {
                    format!("INCOMPATIBLE:{category}")
                }
                orch8_types::release::DiffSeverity::SideEffectRisk => {
                    format!("SIDE_EFFECT_RISK:{category}")
                }
                _ => category,
            }
        })
        .collect();
    let target_blocks: std::collections::BTreeSet<_> =
        sequence_step_blocks(&target).into_iter().collect();
    let completed = state
        .storage
        .get_all_outputs(instance.id)
        .await
        .map_err(|error| ApiError::from_storage(error, "checkpoint compatibility"))?;
    finding_codes.extend(
        completed
            .iter()
            .filter(|output| !output.block_id.as_str().starts_with('_'))
            .filter(|output| !target_blocks.contains(output.block_id.as_str()))
            .map(|output| format!("CHECKPOINT_OUTPUT_REMOVED:{}", output.block_id.as_str())),
    );
    // Planning reports retained-graph incompatibility before the caller asks
    // to apply it. Apply independently checks its coherent source snapshot.
    if !orch8_engine::evaluator::migration_incompatibilities(
        state.storage.as_ref(),
        &instance,
        &target,
    )
    .await
    .map_err(|e| ApiError::Conflict(format!("migration target graph: {e}")))?
    .is_empty()
    {
        finding_codes.push("INCOMPATIBLE:EXECUTION_GRAPH".into());
    }
    finding_codes.sort();
    finding_codes.dedup();
    let historical_validation_passed = Box::pin(validate_migration_history(
        &state,
        MigrationValidationInput {
            tenant_id: &tenant_id,
            continuity_id: body.continuity_id,
            epoch: execution.epoch,
            instance: &instance,
            checkpoint: &source_checkpoint,
            source: &source,
            target: &target,
            completed: &completed,
            transforms: &body.transforms,
        },
    ))
    .await?;
    finding_codes.push(if historical_validation_passed {
        "HISTORICAL_REPLAY_PASS".into()
    } else {
        "HISTORICAL_REPLAY_FAIL".into()
    });
    finding_codes.sort();
    let seed = LiveMigrationPlan {
        id: MigrationPlanId::new(),
        tenant_id,
        continuity_id: body.continuity_id,
        from_sequence_id: source.id,
        from_version: source.version,
        to_sequence_id: target.id,
        to_version: target.version,
        disposition: MigrationDisposition::Pin,
        transforms: Vec::new(),
        finding_codes: Vec::new(),
        rollback_capsule_required: true,
        created_at: Utc::now(),
    };
    let plan = orch8_engine::continuity_advanced::compile_migration_plan(
        seed,
        &finding_codes,
        body.transforms,
        Some(historical_validation_passed),
    )
    .map_err(|error| ApiError::InvalidArgument(error.to_string()))?;
    let retention = body
        .rollback_retention_seconds
        .unwrap_or(86_400)
        .clamp(60, 30 * 86_400);
    let record = LiveMigrationRecord {
        plan: plan.clone(),
        expected_epoch: execution.epoch,
        source_checkpoint,
        source_context: serde_json::to_value(&instance.context)
            .map_err(|error| ApiError::Internal(error.to_string()))?,
        source_state: instance.state,
        rollback_capsule: None,
        state: LiveMigrationState::Planned,
        applied_epoch: None,
        rollback_expires_at: Utc::now() + Duration::seconds(i64::from(retention)),
        applied_at: None,
        rolled_back_at: None,
    };
    async {
        state
            .storage
            .continuity()?
            .save_live_migration(&record)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "migration plan"))?;
    Ok(Json(plan))
}

#[derive(Debug, Deserialize)]
pub(crate) struct LiveMigrationListQuery {
    tenant_id: String,
    before: Option<MigrationPlanId>,
    limit: Option<u32>,
}

#[derive(Debug, Serialize, utoipa::ToSchema)]
pub(crate) struct LiveMigrationPage {
    tenant_id: TenantId,
    continuity_id: ContinuityId,
    plans: Vec<LiveMigrationSummary>,
    next_before: Option<MigrationPlanId>,
}

/// List saved migration plans newest first, without captured context or checkpoints.
#[utoipa::path(
    get,
    path = "/continuity/executions/{id}/migrations",
    tag = "continuity",
    params(
        ("id" = ContinuityId, Path, description = "Continuity execution ID"),
        ("tenant_id" = String, Query, description = "Tenant ID"),
        ("before" = Option<MigrationPlanId>, Query, description = "Cursor from the previous page"),
        ("limit" = Option<u32>, Query, description = "Plans per page (1–50, default 25)")
    ),
    responses(
        (status = 200, description = "Saved migration plans", body = LiveMigrationPage),
        (status = 404, description = "Continuity execution not found")
    )
)]
pub(crate) async fn list_live_migrations(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<ContinuityId>,
    Query(query): Query<LiveMigrationListQuery>,
) -> Result<Json<LiveMigrationPage>, ApiError> {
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
    let limit = query.limit.unwrap_or(25).clamp(1, 50);
    let mut plans = async {
        state
            .storage
            .continuity()?
            .list_live_migrations(&tenant_id, id, query.before, limit + 1)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "migration plans"))?;
    let mut next_before = None;
    if plans.len() > limit as usize {
        plans.truncate(limit as usize);
        next_before = plans.last().map(|plan| plan.id);
    }
    Ok(Json(LiveMigrationPage {
        tenant_id,
        continuity_id: id,
        plans,
        next_before,
    }))
}

pub(super) async fn get_live_migration(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<MigrationPlanId>,
    Query(query): Query<TenantQuery>,
) -> Result<Json<LiveMigrationRecord>, ApiError> {
    let tenant_id = query_tenant(&tenant_ctx, &query.tenant_id)?;
    let record = async {
        state
            .storage
            .continuity()?
            .get_live_migration(&tenant_id, id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "migration plan"))?
    .ok_or_else(|| ApiError::NotFound("migration plan".into()))?;
    Ok(Json(record))
}

#[derive(Debug, Deserialize)]
pub(super) struct ApplyMigrationRequest {
    tenant_id: TenantId,
    #[serde(default)]
    approved: bool,
}

pub(super) async fn apply_live_migration(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<MigrationPlanId>,
    Json(body): Json<ApplyMigrationRequest>,
) -> Result<Json<LiveMigrationRecord>, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    let record = async {
        state
            .storage
            .continuity()?
            .get_live_migration(&tenant_id, id)
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "migration plan"))?
    .ok_or_else(|| ApiError::NotFound("migration plan".into()))?;
    if record.state != LiveMigrationState::Planned {
        return Err(ApiError::Conflict(
            "migration plan is no longer pending".into(),
        ));
    }
    match record.plan.disposition {
        MigrationDisposition::Automatic => {}
        MigrationDisposition::ApprovalRequired if body.approved => {}
        MigrationDisposition::ApprovalRequired => {
            return Err(ApiError::Conflict(
                "migration plan requires explicit approval".into(),
            ));
        }
        MigrationDisposition::Pin | MigrationDisposition::Incompatible => {
            return Err(ApiError::Conflict(
                "migration disposition does not permit apply".into(),
            ));
        }
    }
    let (execution, instance) =
        continuity_instance(&state, &tenant_id, record.plan.continuity_id).await?;
    if execution.epoch != record.expected_epoch
        || instance.sequence_id != record.plan.from_sequence_id
        || instance.state != record.source_state
    {
        return Err(ApiError::Conflict(
            "migration source changed after planning".into(),
        ));
    }
    let target = state
        .storage
        .get_sequence(record.plan.to_sequence_id)
        .await
        .map_err(|error| ApiError::from_storage(error, "target sequence"))?
        .ok_or_else(|| ApiError::NotFound("target sequence".into()))?;
    if target.tenant_id != tenant_id || target.version != record.plan.to_version {
        return Err(ApiError::Conflict("target sequence changed".into()));
    }
    let (rollback_capsule, recovery) =
        local_recovery::prepare(&state, &record, &execution, &instance).await?;
    let target_blocks =
        orch8_engine::evaluator::merged_blocks(state.storage.as_ref(), instance.id, &target)
            .await
            .map_err(|e| ApiError::Conflict(format!("migration target graph: {e}")))?;
    let incompatibilities = orch8_engine::evaluator::migration_snapshot_incompatibilities(
        &recovery.source.instance,
        &target_blocks,
        &recovery.source.execution_state.nodes,
    );
    if !incompatibilities.is_empty() {
        return Err(ApiError::Conflict(format!(
            "migration cannot rebind live nodes: {}",
            incompatibilities.join("; ")
        )));
    }
    let instance = recovery.source.instance;
    let transformed = orch8_engine::continuity_advanced::apply_state_transforms(
        &record.source_checkpoint.checkpoint_data,
        &record.plan.transforms,
    )
    .map_err(|error| ApiError::InvalidArgument(error.to_string()))?;
    let mut next_context = instance.context.clone();
    if let Some(context) = transformed.get("context_snapshot") {
        next_context.data = context.clone();
    }
    let now = Utc::now();
    let mut next_execution = execution.clone();
    next_execution.epoch = execution
        .epoch
        .checked_next()
        .map_err(|error| ApiError::Conflict(error.to_string()))?;
    next_execution.updated_at = now;
    let mut next_record = record.clone();
    next_record.state = LiveMigrationState::Applied;
    next_record.applied_epoch = Some(next_execution.epoch);
    next_record.applied_at = Some(now);
    next_record.rollback_capsule = Some(rollback_capsule);
    let checkpoint = orch8_types::checkpoint::Checkpoint {
        id: uuid::Uuid::now_v7(),
        instance_id: instance.id,
        checkpoint_data: transformed,
        created_at: now,
    };
    let applied = async {
        state
            .storage
            .continuity()?
            .commit_live_migration_transition(orch8_storage::LiveMigrationTransition {
                tenant_id: &tenant_id,
                expected_record: &record,
                next_record: &next_record,
                expected_execution: &execution,
                next_execution: &next_execution,
                expected_instance_state: instance.state,
                expected_instance_updated_at: instance.updated_at,
                expected_checkpoint_id: record.source_checkpoint.id,
                expected_source_fingerprint: &recovery.fingerprint,
                expected_target_sequence: &target,
                next_instance_state: orch8_types::instance::InstanceState::Paused,
                next_fire_at: None,
                next_sequence_id: target.id,
                next_context: &next_context,
                checkpoint: &checkpoint,
                forbid_effects_epoch: None,
            })
            .await
    }
    .await
    .map_err(|error| ApiError::from_storage(error, "migration apply"))?;
    if !applied {
        return Err(ApiError::Conflict(
            "migration apply lost a concurrent compare-and-swap".into(),
        ));
    }
    append_provenance_boundary(
        &state,
        &next_execution,
        "migration_applied",
        "live migration applied",
        &next_record,
    )
    .await?;
    Ok(Json(next_record))
}

#[derive(Debug, Deserialize)]
pub(super) struct RollbackMigrationRequest {
    tenant_id: TenantId,
}

pub(super) async fn rollback_live_migration(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Path(id): Path<MigrationPlanId>,
    Json(body): Json<RollbackMigrationRequest>,
) -> Result<Json<LiveMigrationRecord>, ApiError> {
    let tenant_id = crate::auth::enforce_tenant_create(&tenant_ctx, &body.tenant_id)?;
    let record = state
        .continuity_store("migration plan")?
        .get_live_migration(&tenant_id, id)
        .await
        .map_err(|error| ApiError::from_storage(error, "migration plan"))?
        .ok_or_else(|| ApiError::NotFound("migration plan".into()))?;
    if record.state != LiveMigrationState::Applied || record.rollback_expires_at <= Utc::now() {
        return Err(ApiError::Conflict(
            "migration is not inside its active rollback window".into(),
        ));
    }
    let recovery = local_recovery::load(&state, &record).await?;
    let applied_epoch = record
        .applied_epoch
        .ok_or_else(|| ApiError::Conflict("migration has no applied epoch".into()))?;
    let (execution, instance) =
        continuity_instance(&state, &tenant_id, record.plan.continuity_id).await?;
    if execution.epoch != applied_epoch
        || instance.sequence_id != record.plan.to_sequence_id
        || instance.state != orch8_types::instance::InstanceState::Paused
    {
        return Err(ApiError::Conflict(
            "migration target changed or resumed before rollback".into(),
        ));
    }
    let target_checkpoint = state
        .resource_store("migration target checkpoint")?
        .get_latest_checkpoint(instance.id)
        .await
        .map_err(|e| ApiError::from_storage(e, "migration target checkpoint"))?
        .ok_or_else(|| ApiError::Conflict("migration target checkpoint is missing".into()))?;
    let current_snapshot = local_recovery::capture(
        &state,
        &record,
        &execution,
        record
            .applied_at
            .ok_or_else(|| ApiError::Conflict("migration has no applied timestamp".into()))?,
    )
    .await?;
    let source_context = recovery.instance.context;
    let now = Utc::now();
    let mut next_execution = execution.clone();
    next_execution.epoch = execution
        .epoch
        .checked_next()
        .map_err(|error| ApiError::Conflict(error.to_string()))?;
    next_execution.updated_at = now;
    let mut next_record = record.clone();
    next_record.state = LiveMigrationState::RolledBack;
    next_record.rolled_back_at = Some(now);
    let checkpoint = orch8_types::checkpoint::Checkpoint {
        id: uuid::Uuid::now_v7(),
        instance_id: instance.id,
        checkpoint_data: record.source_checkpoint.checkpoint_data.clone(),
        created_at: now,
    };
    let expected_instance_updated_at = record
        .applied_at
        .ok_or_else(|| ApiError::Conflict("migration has no applied timestamp".into()))?;
    let rolled_back = state
        .continuity_store("migration rollback")?
        .commit_live_migration_transition(orch8_storage::LiveMigrationTransition {
            tenant_id: &tenant_id,
            expected_record: &record,
            next_record: &next_record,
            expected_execution: &execution,
            next_execution: &next_execution,
            expected_instance_state: instance.state,
            expected_instance_updated_at,
            expected_checkpoint_id: target_checkpoint.id,
            expected_source_fingerprint: &current_snapshot.fingerprint,
            expected_target_sequence: &recovery.sequence,
            next_instance_state: record.source_state,
            next_fire_at: recovery.instance.next_fire_at,
            next_sequence_id: record.plan.from_sequence_id,
            next_context: &source_context,
            checkpoint: &checkpoint,
            forbid_effects_epoch: Some(applied_epoch),
        })
        .await
        .map_err(|error| ApiError::from_storage(error, "migration rollback"))?;
    if !rolled_back {
        return Err(ApiError::Conflict(
            "rollback was rejected by stale state or committed target effects".into(),
        ));
    }
    append_provenance_boundary(
        &state,
        &next_execution,
        "migration_rolled_back",
        "live migration rolled back",
        &next_record,
    )
    .await?;
    Ok(Json(next_record))
}
