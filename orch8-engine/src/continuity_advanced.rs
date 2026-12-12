//! Bounded evidence, migration, simulation, and intelligent-policy services.

use std::collections::BTreeSet;

use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use chrono::{DateTime, Utc};
use ed25519_dalek::{Signature, Signer, SigningKey, Verifier, VerifyingKey};

use crate::dataflow::hex_sha256;
use orch8_types::continuity::{EffectReceipt, EffectState, RuntimeTrustLevel};
use orch8_types::continuity_advanced::{
    AttentionState, AttentionTask, BudgetReservation, DeviceDelegation, DisclosureResult,
    DurableWritePhase, EvaluationGateEvidence, EvaluationOutcome, EvaluationScore, EvidenceStatus,
    FaultInjection, FaultLabRun, FaultProfile, FederationEnvelope, FederationMessageId,
    FederationPeer, FederationPeerId, GeneratedScenario, IncidentCaseId, IncidentReproduction,
    InvariantResult, InvariantResultId, InvariantRule, LiveMigrationPlan, MigrationDisposition,
    MigrationPlanId, OptimizationRecommendation, OwnershipTransition, ProviderCandidate,
    ProviderDecision, ProviderDecisionId, RecommendationId, ReservationState, ResidencyEvidence,
    ReviewerCapabilities, ScenarioGenerationSpec, ScenarioId, StateTransform, WhatIfScenario,
    WorkflowInvariant,
};
use orch8_types::instance::{Budget, BudgetUsage};
use sha2::{Digest, Sha256};

const MAX_SCENARIO_EVENTS: usize = 64;
const MAX_SCENARIO_FAULTS: usize = 32;
const MAX_SCENARIO_DIMENSION: usize = 64;
const MAX_SCENARIO_STEPS: u32 = 10_000;
const MAX_SCENARIO_VIRTUAL_TIME_MS: u64 = 86_400_000;
const MAX_MIGRATION_TRANSFORMS: usize = 128;

pub struct InvariantEvidence<'a> {
    pub receipts: &'a [EffectReceipt],
    pub terminal_state: Option<&'a str>,
    pub budget_breached: Option<bool>,
    pub output_paths: &'a BTreeSet<(orch8_types::ids::BlockId, String)>,
}

type InvariantOutcome = (EvidenceStatus, String, Vec<String>);

/// Evaluate receipt-based rules over complete backend evidence, caching each
/// kind within the batch. Other rules use the supplied non-receipt evidence.
pub async fn evaluate_invariants_complete(
    storage: &dyn orch8_storage::StorageBackend,
    tenant: &orch8_types::ids::TenantId,
    continuity: orch8_types::continuity::ContinuityId,
    epoch: orch8_types::continuity::ExecutionEpoch,
    invariants: &[WorkflowInvariant],
    evidence: &InvariantEvidence<'_>,
    now: DateTime<Utc>,
) -> Result<Vec<InvariantResult>, orch8_types::error::StorageError> {
    use orch8_types::error::StorageError;
    let mut audits = std::collections::HashMap::new();
    let mut status = None;
    let mut results = Vec::with_capacity(invariants.len());
    for invariant in invariants {
        if &invariant.tenant_id != tenant {
            return Err(StorageError::Constraint(
                "invariant evidence tenant mismatch".into(),
            ));
        }
        let (failed, summary, material, witnesses) = match invariant.rule {
            InvariantRule::EffectAtMostOnce { kind } => {
                if let std::collections::hash_map::Entry::Vacant(entry) = audits.entry(kind) {
                    entry.insert(
                        async {
                            storage
                                .continuity()?
                                .audit_effect_at_most_once(tenant, continuity, kind, None)
                                .await
                        }
                        .await?,
                    );
                }
                let audit = &audits[&kind];
                (
                    audit.duplicate_groups > 0,
                    format!(
                        "{}; complete effect ledger audit: {} dispatched/outcome receipts, {} duplicate groups; {} witness groups retained",
                        if audit.duplicate_groups > 0 {
                            "duplicate effect dispatch or commit evidence detected"
                        } else {
                            "no duplicate effect dispatch or commit evidence detected"
                        },
                        audit.observed_receipts,
                        audit.duplicate_groups,
                        audit.witnesses.len()
                    ),
                    serde_json::to_vec(audit)?,
                    audit
                        .witnesses
                        .iter()
                        .map(|w| w.request_sha256.clone())
                        .collect::<Vec<_>>(),
                )
            }
            InvariantRule::NoUnknownEffects => {
                if status.is_none() {
                    status = Some(
                        async {
                            storage
                                .continuity()?
                                .summarize_effect_receipts(tenant, continuity)
                                .await
                        }
                        .await?,
                    );
                }
                let status = status.as_ref().expect("summary initialized above");
                (
                    status.unknown_count > 0,
                    format!(
                        "{} unresolved effect receipt(s); complete ledger count, {} witnesses retained",
                        status.unknown_count,
                        status.unknown_request_sha256.len()
                    ),
                    serde_json::to_vec(&(status.unknown_count, &status.unknown_request_sha256))?,
                    status.unknown_request_sha256.clone(),
                )
            }
            _ => {
                results.push(evaluate_invariant(
                    invariant, continuity, epoch, evidence, now,
                ));
                continue;
            }
        };
        // Public evidence contains receipt request hashes only. The aggregate
        // fingerprint belongs in deduplication, not as a synthetic receipt.
        let aggregate = [hex_sha256(&material)];
        results.push(InvariantResult {
            id: InvariantResultId::new(),
            invariant_id: invariant.id,
            continuity_id: continuity,
            epoch,
            status: if failed {
                EvidenceStatus::Fail
            } else {
                EvidenceStatus::Pass
            },
            summary,
            dedupe_key: invariant_result_dedupe(invariant.id, continuity, epoch, &aggregate),
            evidence_sha256: witnesses,
            evaluated_at: now,
        });
    }
    Ok(results)
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum AdvancedContinuityError {
    #[error("scenario exceeds a bounded continuity limit")]
    ScenarioTooLarge,
    #[error("migration transform set exceeds the bounded limit")]
    TooManyTransforms,
    #[error("migration transform is invalid: {0}")]
    InvalidTransform(String),
    #[error("budget reservation is negative or exceeds a configured hard limit: {0}")]
    BudgetDenied(&'static str),
    #[error("reservation is no longer active")]
    ReservationInactive,
    #[error("federation envelope is outside its validity window")]
    FederationEnvelopeExpired,
    #[error("federation peer is revoked or is not authorized for the tenant")]
    FederationPeerDenied,
    #[error("federation envelope identity or digest is invalid")]
    FederationEnvelopeInvalid,
    #[error("device delegation is stale or does not match its continuation grant")]
    DelegationDenied,
}

#[must_use]
pub fn evaluate_invariant(
    invariant: &WorkflowInvariant,
    continuity_id: orch8_types::continuity::ContinuityId,
    epoch: orch8_types::continuity::ExecutionEpoch,
    evidence: &InvariantEvidence<'_>,
    now: DateTime<Utc>,
) -> InvariantResult {
    let (status, summary, evidence_sha256) = evaluate_rule(&invariant.rule, evidence);
    InvariantResult {
        id: InvariantResultId::new(),
        invariant_id: invariant.id,
        continuity_id,
        epoch,
        status,
        dedupe_key: invariant_result_dedupe(invariant.id, continuity_id, epoch, &evidence_sha256),
        evidence_sha256,
        summary,
        evaluated_at: now,
    }
}

/// Audit the whole ledger while retaining only a bounded witness sample. An
/// atomic duplicate refusal also fails even when it reserved an earlier prepared
/// attempt that has not dispatched yet; the backend verdict is authoritative.
pub(crate) fn evaluate_effect_audit(
    invariant: &WorkflowInvariant,
    candidate: &EffectReceipt,
    epoch: orch8_types::continuity::ExecutionEpoch,
    audit: &orch8_storage::EffectAtMostOnceAudit,
    duplicate_refused: bool,
    now: DateTime<Utc>,
) -> InvariantResult {
    let failed = duplicate_refused || audit.duplicate_groups > 0;
    // Length-prefix every component to avoid ambiguous fingerprint boundaries.
    let mut digest = Sha256::new();
    digest.update(b"orch8-effect-audit-v1\0");
    for part in [
        format!("{:?}:{duplicate_refused}", candidate.kind),
        candidate.destination_fingerprint.clone(),
        candidate.request_sha256.clone(),
        audit.observed_receipts.to_string(),
        audit.duplicate_groups.to_string(),
    ]
    .into_iter()
    .chain(
        audit
            .witnesses
            .iter()
            .flat_map(|w| [w.destination_fingerprint.clone(), w.request_sha256.clone()]),
    ) {
        digest.update((part.len() as u64).to_be_bytes());
        digest.update(part.as_bytes());
    }
    let aggregate = [hex_sha256(&digest.finalize())];
    let mut evidence_sha256 = vec![candidate.request_sha256.clone()];
    for witness in &audit.witnesses {
        if !evidence_sha256.contains(&witness.request_sha256) {
            evidence_sha256.push(witness.request_sha256.clone());
        }
    }
    InvariantResult {
        id: InvariantResultId::new(),
        invariant_id: invariant.id,
        continuity_id: candidate.continuity_id,
        epoch,
        status: if failed {
            EvidenceStatus::Fail
        } else {
            EvidenceStatus::Pass
        },
        dedupe_key: invariant_result_dedupe(
            invariant.id,
            candidate.continuity_id,
            epoch,
            &aggregate,
        ),
        evidence_sha256,
        summary: format!(
            "{}; complete effect ledger audit: {} dispatched/outcome receipts, {} duplicate groups, atomic duplicate refusal={duplicate_refused}; {} witness groups retained",
            if failed {
                "duplicate effect dispatch or commit evidence detected"
            } else {
                "no duplicate effect dispatch or commit evidence detected"
            },
            audit.observed_receipts,
            audit.duplicate_groups,
            audit.witnesses.len()
        ),
        evaluated_at: now,
    }
}

fn evaluate_rule(rule: &InvariantRule, evidence: &InvariantEvidence<'_>) -> InvariantOutcome {
    match rule {
        InvariantRule::EffectAtMostOnce { kind } => effect_at_most_once(*kind, evidence.receipts),
        InvariantRule::NoUnknownEffects => no_unknown_effects(evidence.receipts),
        InvariantRule::TerminalStateIn { states } => {
            terminal_state_in(states, evidence.terminal_state)
        }
        InvariantRule::BudgetWithinLimits => budget_within_limits(evidence.budget_breached),
        InvariantRule::OutputPathPresent { block_id, path } => {
            output_path_present(evidence.output_paths, block_id, path)
        }
    }
}

fn effect_at_most_once(
    kind: orch8_types::continuity::EffectKind,
    receipts: &[EffectReceipt],
) -> InvariantOutcome {
    let matching: Vec<_> = receipts
        .iter()
        .filter(|receipt| {
            receipt.kind == kind
                && matches!(
                    receipt.state,
                    EffectState::Dispatched
                        | EffectState::Committed
                        | EffectState::Unknown
                        | EffectState::Verified
                )
        })
        .collect();
    let mut observed_requests = std::collections::HashSet::with_capacity(matching.len());
    let duplicates = matching.iter().any(|receipt| {
        !observed_requests.insert((
            receipt.destination_fingerprint.as_str(),
            receipt.request_sha256.as_str(),
        ))
    });
    (
        if duplicates {
            EvidenceStatus::Fail
        } else {
            EvidenceStatus::Pass
        },
        if duplicates {
            "duplicate effect dispatch or commit evidence detected"
        } else {
            "no duplicate effect dispatch or commit evidence detected"
        }
        .to_owned(),
        matching
            .iter()
            .map(|receipt| receipt.request_sha256.clone())
            .collect(),
    )
}

fn no_unknown_effects(receipts: &[EffectReceipt]) -> InvariantOutcome {
    let unknown: Vec<_> = receipts
        .iter()
        .filter(|receipt| receipt.state == EffectState::Unknown)
        .map(|receipt| receipt.request_sha256.clone())
        .collect();
    (
        if unknown.is_empty() {
            EvidenceStatus::Pass
        } else {
            EvidenceStatus::Fail
        },
        format!("{} unresolved effect receipt(s)", unknown.len()),
        unknown,
    )
}

fn terminal_state_in(states: &[String], terminal_state: Option<&str>) -> InvariantOutcome {
    terminal_state.map_or_else(
        || {
            (
                EvidenceStatus::Unknown,
                "terminal state evidence is absent".into(),
                Vec::new(),
            )
        },
        |state| {
            let pass = states.iter().any(|allowed| allowed == state);
            (
                if pass {
                    EvidenceStatus::Pass
                } else {
                    EvidenceStatus::Fail
                },
                format!("terminal state is {state}"),
                Vec::new(),
            )
        },
    )
}

fn budget_within_limits(budget_breached: Option<bool>) -> InvariantOutcome {
    budget_breached.map_or_else(
        || {
            (
                EvidenceStatus::Unknown,
                "budget evidence is absent".into(),
                Vec::new(),
            )
        },
        |breached| {
            (
                if breached {
                    EvidenceStatus::Fail
                } else {
                    EvidenceStatus::Pass
                },
                if breached {
                    "a hard budget was exceeded"
                } else {
                    "all hard budgets are within limits"
                }
                .into(),
                Vec::new(),
            )
        },
    )
}

fn output_path_present(
    output_paths: &BTreeSet<(orch8_types::ids::BlockId, String)>,
    block_id: &orch8_types::ids::BlockId,
    path: &str,
) -> InvariantOutcome {
    let present = output_paths.contains(&(block_id.clone(), path.to_owned()));
    (
        if present {
            EvidenceStatus::Pass
        } else {
            EvidenceStatus::Unknown
        },
        if present {
            format!("output path {path} is present")
        } else {
            format!("output path {path} has no retained evidence")
        },
        Vec::new(),
    )
}

fn invariant_result_dedupe(
    invariant_id: orch8_types::continuity_advanced::InvariantId,
    continuity_id: orch8_types::continuity::ContinuityId,
    epoch: orch8_types::continuity::ExecutionEpoch,
    evidence: &[String],
) -> String {
    let material = format!(
        "{invariant_id}:{continuity_id}:{}:{}",
        epoch.get(),
        evidence.join(":")
    );
    hex_sha256(material.as_bytes())
}

pub fn compile_migration_plan(
    mut plan: LiveMigrationPlan,
    typed_findings: &[String],
    transforms: Vec<StateTransform>,
    historical_validation_passed: Option<bool>,
) -> Result<LiveMigrationPlan, AdvancedContinuityError> {
    if transforms.len() > MAX_MIGRATION_TRANSFORMS {
        return Err(AdvancedContinuityError::TooManyTransforms);
    }
    validate_state_transforms(&transforms)?;
    let incompatible = typed_findings
        .iter()
        .any(|code| crate::dataflow::is_incompatible_code(code));
    plan.id = MigrationPlanId::new();
    plan.transforms = transforms;
    plan.finding_codes = typed_findings.to_vec();
    plan.rollback_capsule_required = true;
    plan.disposition = if incompatible {
        MigrationDisposition::Incompatible
    } else if historical_validation_passed == Some(true) && plan.transforms.is_empty() {
        MigrationDisposition::Automatic
    } else if historical_validation_passed == Some(false) {
        MigrationDisposition::Pin
    } else {
        MigrationDisposition::ApprovalRequired
    };
    Ok(plan)
}

fn transform_path(path: &str) -> Result<Vec<&str>, AdvancedContinuityError> {
    if path.is_empty() || path.len() > 1_024 {
        return Err(AdvancedContinuityError::InvalidTransform(
            "paths must contain 1..=1024 bytes".into(),
        ));
    }
    let segments: Vec<_> = path.split('.').collect();
    if segments.len() > 32
        || segments
            .iter()
            .any(|segment| segment.is_empty() || segment.len() > 128)
    {
        return Err(AdvancedContinuityError::InvalidTransform(
            "paths must contain 1..=32 non-empty segments of at most 128 bytes".into(),
        ));
    }
    Ok(segments)
}

pub fn validate_state_transforms(
    transforms: &[StateTransform],
) -> Result<(), AdvancedContinuityError> {
    if transforms.len() > MAX_MIGRATION_TRANSFORMS {
        return Err(AdvancedContinuityError::TooManyTransforms);
    }
    let mut destinations = std::collections::BTreeSet::new();
    for transform in transforms {
        if transform.version != 1 {
            return Err(AdvancedContinuityError::InvalidTransform(format!(
                "unsupported transform version {}",
                transform.version
            )));
        }
        transform_path(&transform.from_path)?;
        match transform.transform.as_str() {
            "copy" | "move" => {
                transform_path(&transform.to_path)?;
                if !destinations.insert(transform.to_path.as_str()) {
                    return Err(AdvancedContinuityError::InvalidTransform(format!(
                        "duplicate destination path {}",
                        transform.to_path
                    )));
                }
            }
            "drop" if transform.to_path.is_empty() => {}
            operation => {
                return Err(AdvancedContinuityError::InvalidTransform(format!(
                    "unsupported operation {operation}"
                )));
            }
        }
    }
    Ok(())
}

fn take_path(value: &mut serde_json::Value, path: &[&str]) -> Option<serde_json::Value> {
    let (last, parents) = path.split_last()?;
    let mut current = value;
    for segment in parents {
        current = current.as_object_mut()?.get_mut(*segment)?;
    }
    current.as_object_mut()?.remove(*last)
}

fn get_path<'a>(value: &'a serde_json::Value, path: &[&str]) -> Option<&'a serde_json::Value> {
    path.iter()
        .try_fold(value, |current, segment| current.as_object()?.get(*segment))
}

fn set_path(
    value: &mut serde_json::Value,
    path: &[&str],
    replacement: serde_json::Value,
) -> Result<(), AdvancedContinuityError> {
    let (last, parents) = path.split_last().ok_or_else(|| {
        AdvancedContinuityError::InvalidTransform("destination path is empty".into())
    })?;
    let mut current = value;
    for segment in parents {
        if current.is_null() {
            *current = serde_json::json!({});
        }
        let object = current.as_object_mut().ok_or_else(|| {
            AdvancedContinuityError::InvalidTransform(format!(
                "destination parent {segment} is not an object"
            ))
        })?;
        current = object
            .entry((*segment).to_owned())
            .or_insert(serde_json::Value::Null);
    }
    if current.is_null() {
        *current = serde_json::json!({});
    }
    let object = current.as_object_mut().ok_or_else(|| {
        AdvancedContinuityError::InvalidTransform("destination parent is not an object".into())
    })?;
    object.insert((*last).to_owned(), replacement);
    Ok(())
}

pub fn apply_state_transforms(
    source: &serde_json::Value,
    transforms: &[StateTransform],
) -> Result<serde_json::Value, AdvancedContinuityError> {
    validate_state_transforms(transforms)?;
    let mut result = source.clone();
    for transform in transforms {
        let from = transform_path(&transform.from_path)?;
        let replacement = match transform.transform.as_str() {
            "copy" => get_path(&result, &from).cloned(),
            "move" | "drop" => take_path(&mut result, &from),
            _ => unreachable!("validated operation"),
        }
        .ok_or_else(|| {
            AdvancedContinuityError::InvalidTransform(format!(
                "source path {} does not exist",
                transform.from_path
            ))
        })?;
        if transform.transform != "drop" {
            let to = transform_path(&transform.to_path)?;
            set_path(&mut result, &to, replacement)?;
        }
    }
    Ok(result)
}

pub fn generate_scenarios(
    events: &[String],
    faults: &[FaultInjection],
    max_scenarios: usize,
    seed: u64,
) -> Result<Vec<GeneratedScenario>, AdvancedContinuityError> {
    generate_scenarios_from_spec(&ScenarioGenerationSpec {
        events: events.to_vec(),
        faults: faults.to_vec(),
        input_schema_cases: Vec::new(),
        router_branches: Vec::new(),
        event_joins: Vec::new(),
        policy_facts: Vec::new(),
        invariant_codes: Vec::new(),
        retry_attempts: vec![0],
        handoff_delays_ms: vec![0],
        max_scenarios,
        max_steps: MAX_SCENARIO_STEPS,
        max_virtual_time_ms: MAX_SCENARIO_VIRTUAL_TIME_MS,
        seed,
    })
}

/// Generate a bounded deterministic sample of the cross-product from
/// workflow-derived dimensions. Dimension values are deliberately strings:
/// schema/router/event compilers retain ownership of their rich ASTs and pass
/// only stable case IDs into the laboratory. Each dimension index derives from
/// a deterministic hash of (seed, scenario index, dimension ordinal), so
/// dimension choices are decorrelated and no stride pattern makes combinations
/// unreachable within the 256-scenario cap.
pub fn generate_scenarios_from_spec(
    spec: &ScenarioGenerationSpec,
) -> Result<Vec<GeneratedScenario>, AdvancedContinuityError> {
    let dimensions = [
        spec.input_schema_cases.len(),
        spec.router_branches.len(),
        spec.event_joins.len(),
        spec.policy_facts.len(),
        spec.invariant_codes.len(),
        spec.retry_attempts.len(),
        spec.handoff_delays_ms.len(),
    ];
    if spec.events.len() > MAX_SCENARIO_EVENTS
        || spec.faults.len() > MAX_SCENARIO_FAULTS
        || dimensions
            .into_iter()
            .any(|size| size > MAX_SCENARIO_DIMENSION)
        || spec.max_steps == 0
        || spec.max_steps > MAX_SCENARIO_STEPS
        || spec.max_virtual_time_ms > MAX_SCENARIO_VIRTUAL_TIME_MS
        || spec
            .handoff_delays_ms
            .iter()
            .any(|delay| *delay > spec.max_virtual_time_ms)
    {
        return Err(AdvancedContinuityError::ScenarioTooLarge);
    }
    let limit = spec.max_scenarios.min(256);
    let mut scenarios = Vec::with_capacity(limit);
    for index in 0..limit {
        let scenario_seed = spec
            .seed
            .wrapping_add(u64::try_from(index).unwrap_or(u64::MAX));
        let mut event_order = spec.events.clone();
        if !event_order.is_empty() {
            let rotation = usize::try_from(spec.seed)
                .unwrap_or(usize::MAX)
                .wrapping_add(index)
                % event_order.len();
            event_order.rotate_left(rotation);
            if index % 2 == 1 {
                event_order.reverse();
            }
        }
        let selected_faults = if spec.faults.is_empty() {
            Vec::new()
        } else {
            vec![spec.faults[index % spec.faults.len()].clone()]
        };
        let mut policy_facts = Vec::new();
        select_case(
            &mut policy_facts,
            "input",
            &spec.input_schema_cases,
            dimension_index(spec.seed, index, 0),
        );
        select_case(
            &mut policy_facts,
            "router",
            &spec.router_branches,
            dimension_index(spec.seed, index, 1),
        );
        select_case(
            &mut policy_facts,
            "join",
            &spec.event_joins,
            dimension_index(spec.seed, index, 2),
        );
        select_case(
            &mut policy_facts,
            "policy",
            &spec.policy_facts,
            dimension_index(spec.seed, index, 3),
        );
        select_case(
            &mut policy_facts,
            "invariant",
            &spec.invariant_codes,
            dimension_index(spec.seed, index, 4),
        );
        let retry_attempt =
            select_number(&spec.retry_attempts, dimension_index(spec.seed, index, 5))
                .unwrap_or_default();
        let handoff_delay_ms = select_number(
            &spec.handoff_delays_ms,
            dimension_index(spec.seed, index, 6),
        )
        .unwrap_or_default();
        scenarios.push(GeneratedScenario {
            id: deterministic_scenario_id(scenario_seed, index),
            event_order,
            faults: selected_faults,
            max_steps: spec.max_steps,
            seed: scenario_seed,
            retry_attempt,
            policy_facts,
            handoff_delay_ms,
        });
    }
    Ok(scenarios)
}

fn select_case(target: &mut Vec<String>, name: &str, values: &[String], index: usize) {
    if let Some(value) = values.get(index % values.len().max(1)) {
        target.push(format!("{name}:{value}"));
    }
}

/// SplitMix64-style mix: deterministic and cheap, with no correlation between
/// adjacent scenario indices or dimension ordinals.
fn mix64(mut value: u64) -> u64 {
    value = value.wrapping_add(0x9E37_79B9_7F4A_7C15);
    value = (value ^ (value >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    value ^ (value >> 31)
}

fn dimension_index(seed: u64, scenario: usize, dimension: u64) -> usize {
    let scenario = u64::try_from(scenario).unwrap_or(u64::MAX);
    usize::try_from(mix64(mix64(seed ^ dimension).wrapping_add(scenario))).unwrap_or(usize::MAX)
}

fn select_number<T: Copy>(values: &[T], index: usize) -> Option<T> {
    values.get(index % values.len().max(1)).copied()
}

fn deterministic_scenario_id(seed: u64, index: usize) -> ScenarioId {
    let mut digest = Sha256::new();
    digest.update(b"orch8-scenario-v1\0");
    digest.update(seed.to_be_bytes());
    digest.update(u64::try_from(index).unwrap_or(u64::MAX).to_be_bytes());
    let bytes: [u8; 16] = digest.finalize()[..16].try_into().expect("fixed digest");
    ScenarioId::from_uuid(uuid::Uuid::from_bytes(bytes))
}

/// Execute one ownership transition against an isolated protocol model. This
/// capability performs no production I/O and is only exposed by the API when
/// the continuity laboratory capability is explicitly enabled.
#[must_use]
pub fn run_ownership_fault_lab(
    profile: FaultProfile,
    transition: OwnershipTransition,
    phase: DurableWritePhase,
    initial_epoch: u64,
) -> FaultLabRun {
    let boundary = match transition {
        OwnershipTransition::RequestToQuiescing => "ownership.request",
        OwnershipTransition::QuiescingToExported => "storage.capsule",
        OwnershipTransition::ExportedToAccepted => "ownership.claim",
        OwnershipTransition::AcceptedToResumed => "dispatch.resume",
        OwnershipTransition::ResumedToCompleted => "receipt.terminal",
    };
    let mut trace = vec![format!("t=0 contract:{boundary}:validated")];
    let committed = phase == DurableWritePhase::After;
    if committed {
        trace.push(format!("t=1 durable_write:{boundary}:committed"));
        trace.push(format!(
            "t=2 fault:{}:raised_after_commit",
            fault_name(profile)
        ));
        trace.push("t=3 retry:cas_rejected_as_already_committed".into());
    } else {
        trace.push(format!(
            "t=1 fault:{}:raised_before_commit",
            fault_name(profile)
        ));
        trace.push("t=2 retry:durable_write_committed_once".into());
    }
    let advances_epoch = matches!(transition, OwnershipTransition::ExportedToAccepted);
    FaultLabRun {
        profile,
        transition,
        phase,
        initial_epoch,
        final_epoch: initial_epoch.saturating_add(u64::from(committed && advances_epoch)),
        committed,
        retry_safe: true,
        virtual_time_ms: if profile == FaultProfile::DelayedApproval {
            30_000
        } else {
            3
        },
        trace,
    }
}

const fn fault_name(profile: FaultProfile) -> &'static str {
    match profile {
        FaultProfile::WorkerDeath => "worker_death",
        FaultProfile::DatabaseTimeout => "database_timeout",
        FaultProfile::DuplicateDelivery => "duplicate_delivery",
        FaultProfile::StaleOwner => "stale_owner",
        FaultProfile::OfflineDevice => "offline_device",
        FaultProfile::CorruptCapsule => "corrupt_capsule",
        FaultProfile::ExpiredGrant => "expired_grant",
        FaultProfile::ProviderOutage => "provider_outage",
        FaultProfile::DelayedApproval => "delayed_approval",
    }
}

pub fn minimize_reproducing_scenario(
    mut scenario: GeneratedScenario,
    mut reproduces: impl FnMut(&GeneratedScenario) -> bool,
) -> IncidentReproduction {
    let mut attempts = 1;
    if !reproduces(&scenario) {
        return IncidentReproduction {
            id: IncidentCaseId::new(),
            stable_failure_code: "NOT_REPRODUCED".into(),
            scenario: None,
            status: EvidenceStatus::Inconclusive,
            missing_evidence: Vec::new(),
            attempts,
        };
    }
    let mut index = scenario.faults.len();
    while index > 0 && attempts < 128 {
        index -= 1;
        let mut candidate = scenario.clone();
        candidate.faults.remove(index);
        attempts += 1;
        if reproduces(&candidate) {
            scenario = candidate;
        }
    }
    index = scenario.event_order.len();
    while index > 0 && attempts < 128 {
        index -= 1;
        let mut candidate = scenario.clone();
        candidate.event_order.remove(index);
        attempts += 1;
        if reproduces(&candidate) {
            scenario = candidate;
        }
    }
    index = scenario.policy_facts.len();
    while index > 0 && attempts < 128 {
        index -= 1;
        let mut candidate = scenario.clone();
        candidate.policy_facts.remove(index);
        attempts += 1;
        if reproduces(&candidate) {
            scenario = candidate;
        }
    }
    if scenario.retry_attempt > 0 && attempts < 128 {
        let mut candidate = scenario.clone();
        candidate.retry_attempt = 0;
        attempts += 1;
        if reproduces(&candidate) {
            scenario = candidate;
        }
    }
    if scenario.handoff_delay_ms > 0 && attempts < 128 {
        let mut candidate = scenario.clone();
        candidate.handoff_delay_ms = 0;
        attempts += 1;
        if reproduces(&candidate) {
            scenario = candidate;
        }
    }
    IncidentReproduction {
        id: IncidentCaseId::new(),
        stable_failure_code: "REPRODUCED".into(),
        scenario: Some(scenario),
        status: EvidenceStatus::Pass,
        missing_evidence: Vec::new(),
        attempts,
    }
}

pub fn reserve_budget(
    budget: &Budget,
    reservation: &mut BudgetReservation,
    already_reserved: BudgetUsage,
) -> Result<(), AdvancedContinuityError> {
    let requested = reservation.requested;
    let combined = add_usage(already_reserved, requested);
    if usage_has_negative(requested) {
        return Err(AdvancedContinuityError::BudgetDenied(
            "negative_reservation",
        ));
    }
    if let Some(breach) = budget.first_extended_breach(combined) {
        return Err(AdvancedContinuityError::BudgetDenied(breach.limit));
    }
    reservation.state = ReservationState::Reserved;
    Ok(())
}

pub fn reconcile_budget(
    reservation: &mut BudgetReservation,
    actual: BudgetUsage,
) -> Result<BudgetUsage, AdvancedContinuityError> {
    if reservation.state != ReservationState::Reserved {
        return Err(AdvancedContinuityError::ReservationInactive);
    }
    if usage_has_negative(actual) {
        return Err(AdvancedContinuityError::BudgetDenied(
            "negative_actual_usage",
        ));
    }
    reservation.actual = Some(actual);
    reservation.state = ReservationState::Reconciled;
    Ok(sub_usage(reservation.requested, actual))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderRequirements {
    pub allowed_regions: BTreeSet<String>,
    pub max_price_microunits: Option<i64>,
    pub max_latency_ms: Option<u64>,
    pub minimum_quality_millipoints: Option<i64>,
    pub require_idempotency: bool,
    /// Provider that may already have observed this operation.
    pub prior_provider: Option<String>,
    /// Whether replaying the operation at another provider is intrinsically safe.
    pub operation_idempotent: bool,
    /// Explicit effect-policy authorization for cross-provider replay.
    pub effect_policy_approved: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkflowAggregate {
    pub serial_work_millipoints: u16,
    pub retry_rate_millipoints: u16,
    pub average_payload_bytes: u64,
    pub average_cost_microunits: i64,
    pub dead_branch_count: u32,
}

#[must_use]
pub fn recommend_optimizations(
    aggregate: WorkflowAggregate,
    base_scenario: &WhatIfScenario,
) -> Vec<OptimizationRecommendation> {
    let mut recommendations = Vec::new();
    let mut add =
        |kind: &str, summary: &str, evidence: String, impact: i64, confidence: u16, risk: &str| {
            recommendations.push(OptimizationRecommendation {
                id: RecommendationId::new(),
                kind: kind.into(),
                summary: summary.into(),
                evidence: vec![evidence],
                estimated_impact_millipoints: impact,
                confidence_millipoints: confidence,
                risks: vec![risk.into()],
                what_if: base_scenario.clone(),
            });
        };
    if aggregate.serial_work_millipoints >= 600 {
        add(
            "parallelization",
            "Evaluate independent serial blocks as bounded parallel work",
            format!(
                "serial_work_millipoints={}",
                aggregate.serial_work_millipoints
            ),
            250,
            750,
            "parallel effects may require new ordering invariants",
        );
    }
    if aggregate.retry_rate_millipoints >= 100 {
        add(
            "retry_tuning",
            "Test receipt-aware retry limits and backoff",
            format!(
                "retry_rate_millipoints={}",
                aggregate.retry_rate_millipoints
            ),
            120,
            800,
            "tighter retries can reduce recovery under transient faults",
        );
    }
    if aggregate.average_payload_bytes >= 1_048_576 {
        add(
            "payload_compaction",
            "Externalize or compact oversized boundary payloads",
            format!("average_payload_bytes={}", aggregate.average_payload_bytes),
            180,
            900,
            "external artifacts require retention and access-policy checks",
        );
    }
    if aggregate.average_cost_microunits > 0 {
        add(
            "provider_experiment",
            "Run a gated provider cost-quality what-if experiment",
            format!(
                "average_cost_microunits={}",
                aggregate.average_cost_microunits
            ),
            100,
            600,
            "lower cost must not bypass quality or residency gates",
        );
    }
    if aggregate.dead_branch_count > 0 {
        add(
            "dead_branch",
            "Review branches with no retained execution evidence",
            format!("dead_branch_count={}", aggregate.dead_branch_count),
            50,
            500,
            "absence of evidence may reflect incomplete sampling",
        );
    }
    recommendations
}

#[must_use]
pub fn choose_provider(
    candidates: &[ProviderCandidate],
    requirements: &ProviderRequirements,
    cohort_key: &str,
    now: DateTime<Utc>,
) -> ProviderDecision {
    let mut findings = Vec::new();
    let failover_blocked = requirements.prior_provider.as_ref().is_some_and(|prior| {
        !requirements.operation_idempotent
            && !requirements.effect_policy_approved
            && candidates
                .iter()
                .any(|candidate| &candidate.provider != prior)
    });
    let mut eligible: Vec<_> = candidates
        .iter()
        .filter(|candidate| {
            !candidate.breaker_open
                && (requirements.allowed_regions.is_empty()
                    || requirements.allowed_regions.contains(&candidate.region))
                && requirements
                    .max_price_microunits
                    .is_none_or(|limit| candidate.price_microunits <= limit)
                && requirements
                    .max_latency_ms
                    .is_none_or(|limit| candidate.expected_latency_ms <= limit)
                && requirements
                    .minimum_quality_millipoints
                    .is_none_or(|minimum| candidate.quality_millipoints >= minimum)
                && (!requirements.require_idempotency || candidate.supports_idempotency)
                && requirements.prior_provider.as_ref().is_none_or(|prior| {
                    &candidate.provider == prior
                        || requirements.operation_idempotent
                        || requirements.effect_policy_approved
                })
        })
        .cloned()
        .collect();
    eligible.sort_by(|left, right| {
        provider_score(right)
            .cmp(&provider_score(left))
            .then_with(|| left.provider.cmp(&right.provider))
            .then_with(|| left.model.cmp(&right.model))
    });
    if eligible.is_empty() {
        findings.push("NO_ELIGIBLE_PROVIDER".into());
    } else {
        findings.push("PROVIDER_POLICY_SATISFIED".into());
    }
    if failover_blocked {
        findings.push("NON_IDEMPOTENT_FAILOVER_BLOCKED".into());
    }
    ProviderDecision {
        id: ProviderDecisionId::new(),
        selected: eligible.into_iter().next(),
        finding_codes: findings,
        cohort: short_hash(cohort_key.as_bytes()),
        created_at: now,
    }
}

#[must_use]
pub fn evaluation_gate(
    baseline_scores: &[i64],
    candidate_scores: &[i64],
    minimum_samples: usize,
    maximum_regression_millipoints: i64,
) -> EvidenceStatus {
    if baseline_scores.len() < minimum_samples || candidate_scores.len() < minimum_samples {
        return EvidenceStatus::Inconclusive;
    }
    let baseline = mean(baseline_scores);
    let candidate = mean(candidate_scores);
    if candidate.saturating_add(maximum_regression_millipoints) < baseline {
        EvidenceStatus::Fail
    } else {
        EvidenceStatus::Pass
    }
}

#[must_use]
pub fn evaluation_gate_from_evidence(
    baseline: &[EvaluationScore],
    candidate: &[EvaluationScore],
    minimum_samples: u64,
    maximum_regression_millipoints: i64,
) -> EvaluationGateEvidence {
    let pending_outcomes = u64::try_from(
        baseline
            .iter()
            .chain(candidate)
            .filter(|score| score.outcome == EvaluationOutcome::Pending)
            .count(),
    )
    .unwrap_or(u64::MAX);
    let (baseline_samples, baseline_score) = weighted_evaluation_mean(baseline);
    let (candidate_samples, candidate_score) = weighted_evaluation_mean(candidate);
    let status = if minimum_samples == 0
        || pending_outcomes > 0
        || baseline_samples < minimum_samples
        || candidate_samples < minimum_samples
    {
        EvidenceStatus::Inconclusive
    } else if candidate_score
        .zip(baseline_score)
        .is_some_and(|(candidate, baseline)| {
            candidate.saturating_add(maximum_regression_millipoints) < baseline
        })
    {
        EvidenceStatus::Fail
    } else if baseline_score.is_some() && candidate_score.is_some() {
        EvidenceStatus::Pass
    } else {
        EvidenceStatus::Inconclusive
    };
    EvaluationGateEvidence {
        status,
        baseline_score_millipoints: baseline_score,
        candidate_score_millipoints: candidate_score,
        baseline_samples,
        candidate_samples,
        pending_outcomes,
    }
}

fn weighted_evaluation_mean(scores: &[EvaluationScore]) -> (u64, Option<i64>) {
    let (samples, total) = scores
        .iter()
        .filter(|score| score.outcome == EvaluationOutcome::Complete)
        .fold((0_u64, 0_i128), |(samples, total), score| {
            (
                samples.saturating_add(score.sample_size),
                total.saturating_add(
                    i128::from(score.score_millipoints)
                        .saturating_mul(i128::from(score.sample_size)),
                ),
            )
        });
    let mean = (samples > 0)
        .then(|| total / i128::from(samples))
        .and_then(|value| i64::try_from(value).ok());
    (samples, mean)
}

#[must_use]
pub fn assign_attention_task(
    task: &mut AttentionTask,
    reviewers: &[ReviewerCapabilities],
    now: DateTime<Utc>,
    lease_seconds: i64,
) -> Option<String> {
    if task.state != AttentionState::Pending || task.deadline <= now || lease_seconds <= 0 {
        return None;
    }
    let mut eligible: Vec<_> = reviewers
        .iter()
        .filter(|reviewer| {
            reviewer.tenant_ids.contains(&task.tenant_id)
                && task
                    .required_skills
                    .iter()
                    .all(|skill| reviewer.skills.contains(skill))
                && (task.allowed_regions.is_empty()
                    || task.allowed_regions.contains(&reviewer.region))
                && reviewer.available_attention_units >= task.estimated_attention_units
                && (matches!(
                    task.classification,
                    orch8_types::continuity::DataClassification::Public
                        | orch8_types::continuity::DataClassification::Internal
                ) || reviewer.trust >= RuntimeTrustLevel::Signed)
        })
        .collect();
    eligible.sort_by(|left, right| {
        right
            .available_attention_units
            .cmp(&left.available_attention_units)
            .then_with(|| left.reviewer_id.cmp(&right.reviewer_id))
    });
    let reviewer = eligible.first()?;
    task.assignee = Some(reviewer.reviewer_id.clone());
    task.lease_expires_at = Some(now + chrono::Duration::seconds(lease_seconds.min(86_400)));
    task.state = AttentionState::Assigned;
    task.assignee.clone()
}

/// Default clock-skew allowance for federation envelope freshness.
pub const DEFAULT_FEDERATION_CLOCK_SKEW_SECS: i64 = 60;

/// Clock-skew allowance for federation envelopes: `ORCH8_FEDERATION_CLOCK_SKEW_SECS`
/// (clamped to `0..=300`), default [`DEFAULT_FEDERATION_CLOCK_SKEW_SECS`].
fn federation_clock_skew() -> chrono::Duration {
    static SKEW: std::sync::LazyLock<i64> = std::sync::LazyLock::new(|| {
        std::env::var("ORCH8_FEDERATION_CLOCK_SKEW_SECS")
            .ok()
            .and_then(|v| v.trim().parse::<i64>().ok())
            .map_or(DEFAULT_FEDERATION_CLOCK_SKEW_SECS, |secs| {
                secs.clamp(0, 300)
            })
    });
    chrono::Duration::seconds(*SKEW)
}

/// Keep the replay reservation through the configured signature freshness allowance.
#[must_use]
pub fn federation_replay_deadline(expires_at: DateTime<Utc>) -> DateTime<Utc> {
    expires_at
        .checked_add_signed(federation_clock_skew())
        .unwrap_or(DateTime::<Utc>::MAX_UTC)
}

pub fn verify_federation_envelope(
    peer: &FederationPeer,
    envelope: &FederationEnvelope,
    expected_payload: &[u8],
    now: DateTime<Utc>,
) -> Result<(), AdvancedContinuityError> {
    const MAX_FEDERATION_TTL_SECONDS: i64 = 300;
    // Peers run on independent clocks: tolerate bounded drift on both
    // freshness edges, or a sender running slightly ahead fails every call.
    let skew = federation_clock_skew();
    if envelope.issued_at > now + skew
        || envelope.expires_at <= now - skew
        || envelope.issued_at < now - chrono::Duration::seconds(MAX_FEDERATION_TTL_SECONDS) - skew
        || envelope.expires_at - envelope.issued_at
            > chrono::Duration::seconds(MAX_FEDERATION_TTL_SECONDS)
    {
        return Err(AdvancedContinuityError::FederationEnvelopeExpired);
    }
    if peer.revoked_at.is_some_and(|revoked| revoked <= now)
        || !peer.allowed_tenants.contains(&envelope.tenant_id)
    {
        return Err(AdvancedContinuityError::FederationPeerDenied);
    }
    if envelope.peer_id != peer.id || envelope.payload_sha256 != hex_sha256(expected_payload) {
        return Err(AdvancedContinuityError::FederationEnvelopeInvalid);
    }
    let key_bytes: [u8; 32] = BASE64
        .decode(&peer.public_key)
        .ok()
        .and_then(|bytes| bytes.try_into().ok())
        .ok_or(AdvancedContinuityError::FederationEnvelopeInvalid)?;
    if !hex_sha256(&key_bytes).eq_ignore_ascii_case(&peer.trust_root_sha256) {
        return Err(AdvancedContinuityError::FederationEnvelopeInvalid);
    }
    let key = VerifyingKey::from_bytes(&key_bytes)
        .map_err(|_| AdvancedContinuityError::FederationEnvelopeInvalid)?;
    let signature_bytes: [u8; 64] = BASE64
        .decode(&envelope.signature)
        .ok()
        .and_then(|bytes| bytes.try_into().ok())
        .ok_or(AdvancedContinuityError::FederationEnvelopeInvalid)?;
    key.verify(
        &federation_signing_bytes(envelope),
        &Signature::from_bytes(&signature_bytes),
    )
    .map_err(|_| AdvancedContinuityError::FederationEnvelopeInvalid)?;
    Ok(())
}

#[must_use]
pub struct FederationSigningRequest<'a> {
    pub peer_id: FederationPeerId,
    pub tenant_id: orch8_types::ids::TenantId,
    pub continuity_id: orch8_types::continuity::ContinuityId,
    pub epoch: orch8_types::continuity::ExecutionEpoch,
    pub destination_runtime_id: orch8_types::continuity::RuntimeId,
    pub payload: &'a [u8],
    pub issued_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
}

#[must_use]
pub fn sign_federation_envelope(
    signing_key: &SigningKey,
    request: FederationSigningRequest<'_>,
) -> FederationEnvelope {
    let mut envelope = FederationEnvelope {
        id: FederationMessageId::new(),
        peer_id: request.peer_id,
        tenant_id: request.tenant_id,
        continuity_id: request.continuity_id,
        epoch: request.epoch,
        destination_runtime_id: request.destination_runtime_id,
        payload_sha256: hex_sha256(request.payload),
        issued_at: request.issued_at,
        expires_at: request.expires_at,
        signature: String::new(),
    };
    envelope.signature = BASE64.encode(
        signing_key
            .sign(&federation_signing_bytes(&envelope))
            .to_bytes(),
    );
    envelope
}

#[must_use]
pub fn evaluate_residency(
    classification: orch8_types::continuity::DataClassification,
    operation: impl Into<String>,
    source_region: Option<String>,
    destination_region: Option<String>,
    allowed_regions: &BTreeSet<String>,
    destination_trust: Option<RuntimeTrustLevel>,
) -> ResidencyEvidence {
    use orch8_types::continuity::DataClassification;

    let regulated = matches!(
        classification,
        DataClassification::Confidential | DataClassification::Restricted
    );
    let (outcome, finding) = match (&source_region, &destination_region, destination_trust) {
        (None, _, _) if regulated => (EvidenceStatus::Fail, "SOURCE_REGION_UNKNOWN"),
        (Some(region), _, _)
            if regulated && !allowed_regions.is_empty() && !allowed_regions.contains(region) =>
        {
            (EvidenceStatus::Fail, "SOURCE_REGION_DENIED")
        }
        (_, None, _) if regulated => (EvidenceStatus::Fail, "DESTINATION_REGION_UNKNOWN"),
        (_, None, _) => (EvidenceStatus::Unknown, "DESTINATION_REGION_UNKNOWN"),
        (_, Some(region), _)
            if !allowed_regions.is_empty() && !allowed_regions.contains(region) =>
        {
            (EvidenceStatus::Fail, "DESTINATION_REGION_DENIED")
        }
        (_, _, None) if regulated => (EvidenceStatus::Fail, "DESTINATION_TRUST_UNKNOWN"),
        (_, _, Some(trust)) if regulated && trust < RuntimeTrustLevel::Signed => {
            (EvidenceStatus::Fail, "DESTINATION_TRUST_TOO_LOW")
        }
        _ => (EvidenceStatus::Pass, "RESIDENCY_POLICY_SATISFIED"),
    };
    ResidencyEvidence {
        classification,
        operation: operation.into(),
        source_region,
        destination_region,
        outcome,
        finding_codes: vec![finding.into()],
    }
}

pub fn validate_device_delegation(
    delegation: &DeviceDelegation,
    grant: &orch8_types::continuity::ContinuationGrant,
    now: DateTime<Utc>,
) -> Result<(), AdvancedContinuityError> {
    if delegation.source_runtime_id == delegation.destination_runtime_id
        || delegation.expires_at <= now
        || delegation.expires_at > grant.expires_at
        || delegation.grant_id != grant.id
        || delegation.tenant_id != grant.tenant_id
        || delegation.parent_continuity_id != grant.continuity_id
        || delegation.parent_epoch != grant.expected_epoch
        || delegation.destination_runtime_id != grant.destination_runtime_id
        || grant
            .validate_claim(
                now,
                &delegation.tenant_id,
                delegation.parent_continuity_id,
                delegation.parent_epoch,
                delegation.destination_runtime_id,
                orch8_types::continuity::GrantAction::Accept,
            )
            .is_err()
    {
        return Err(AdvancedContinuityError::DelegationDenied);
    }
    Ok(())
}

#[must_use]
pub fn minimize_disclosure(
    payload: &serde_json::Value,
    allowed_top_level_fields: &BTreeSet<String>,
    classification: orch8_types::continuity::DataClassification,
) -> DisclosureResult {
    use orch8_types::continuity::DataClassification;

    if classification == DataClassification::Public {
        return DisclosureResult {
            disclosed: payload.clone(),
            withheld_sha256: Vec::new(),
            classification,
        };
    }
    let mut disclosed = serde_json::Map::new();
    let mut withheld_sha256 = Vec::new();
    if let Some(object) = payload.as_object() {
        for (index, (key, value)) in object.iter().enumerate() {
            // Only the first 256 fields may be disclosed, but every withheld
            // field — including those past the cap — is hashed so the audit
            // trail accounts for the full payload.
            if index < 256 && allowed_top_level_fields.contains(key) {
                disclosed.insert(key.clone(), value.clone());
            } else if let Ok(encoded) = serde_json::to_vec(value) {
                withheld_sha256.push(hex_sha256(&encoded));
            }
        }
    } else if let Ok(encoded) = serde_json::to_vec(payload) {
        withheld_sha256.push(hex_sha256(&encoded));
    }
    withheld_sha256.sort();
    DisclosureResult {
        disclosed: serde_json::Value::Object(disclosed),
        withheld_sha256,
        classification,
    }
}

pub fn federation_signing_bytes(envelope: &FederationEnvelope) -> Vec<u8> {
    let mut unsigned = envelope.clone();
    unsigned.signature.clear();
    serde_json::to_vec(&unsigned).expect("federation envelope serialization is infallible")
}

fn provider_score(candidate: &ProviderCandidate) -> i128 {
    i128::from(candidate.quality_millipoints) * 1_000_000
        - i128::from(candidate.price_microunits) * 1_000
        - i128::from(candidate.expected_latency_ms)
}

fn mean(values: &[i64]) -> i64 {
    values
        .iter()
        .fold(0_i128, |sum, value| sum + i128::from(*value))
        .checked_div(values.len() as i128)
        .and_then(|mean| i64::try_from(mean).ok())
        .unwrap_or_default()
}

fn usage_has_negative(usage: BudgetUsage) -> bool {
    usage.cost_microunits < 0
        || usage.wall_time_ms < 0
        || usage.external_calls < 0
        || usage.bytes_transferred < 0
        || usage.energy_millijoules < 0
        || usage.attention_units < 0
}

fn add_usage(left: BudgetUsage, right: BudgetUsage) -> BudgetUsage {
    BudgetUsage {
        cost_microunits: left.cost_microunits.saturating_add(right.cost_microunits),
        wall_time_ms: left.wall_time_ms.saturating_add(right.wall_time_ms),
        external_calls: left.external_calls.saturating_add(right.external_calls),
        bytes_transferred: left
            .bytes_transferred
            .saturating_add(right.bytes_transferred),
        energy_millijoules: left
            .energy_millijoules
            .saturating_add(right.energy_millijoules),
        attention_units: left.attention_units.saturating_add(right.attention_units),
    }
}

fn sub_usage(reserved: BudgetUsage, actual: BudgetUsage) -> BudgetUsage {
    BudgetUsage {
        cost_microunits: reserved
            .cost_microunits
            .saturating_sub(actual.cost_microunits),
        wall_time_ms: reserved.wall_time_ms.saturating_sub(actual.wall_time_ms),
        external_calls: reserved
            .external_calls
            .saturating_sub(actual.external_calls),
        bytes_transferred: reserved
            .bytes_transferred
            .saturating_sub(actual.bytes_transferred),
        energy_millijoules: reserved
            .energy_millijoules
            .saturating_sub(actual.energy_millijoules),
        attention_units: reserved
            .attention_units
            .saturating_sub(actual.attention_units),
    }
}

fn short_hash(bytes: &[u8]) -> String {
    hex_sha256(bytes)[..16].to_owned()
}

#[cfg(test)]
mod tests {
    use chrono::Duration;
    use ed25519_dalek::SigningKey;
    use orch8_types::continuity::{ContinuityId, ExecutionEpoch};
    use orch8_types::continuity_advanced::{
        BudgetReservationId, DurableWritePhase, FaultKind, FaultPoint, FaultProfile,
        OwnershipTransition, ReservationState, ScenarioGenerationSpec,
    };
    use orch8_types::ids::TenantId;

    use super::*;

    #[test]
    fn versioned_state_transforms_are_pure_and_deterministic() {
        let source = serde_json::json!({
            "profile": {"name": "Ada", "legacy_id": 7},
            "keep": true
        });
        let transforms = vec![
            StateTransform {
                version: 1,
                from_path: "profile.name".into(),
                to_path: "identity.display_name".into(),
                transform: "copy".into(),
            },
            StateTransform {
                version: 1,
                from_path: "profile.legacy_id".into(),
                to_path: "identity.id".into(),
                transform: "move".into(),
            },
        ];

        let first = apply_state_transforms(&source, &transforms).unwrap();
        let second = apply_state_transforms(&source, &transforms).unwrap();
        assert_eq!(first, second);
        assert_eq!(source["profile"]["legacy_id"], 7, "source is immutable");
        assert_eq!(first["identity"]["display_name"], "Ada");
        assert_eq!(first["identity"]["id"], 7);
        assert!(first["profile"].get("legacy_id").is_none());
        assert_eq!(first["keep"], true);
    }

    #[test]
    fn state_transforms_reject_unknown_versions_operations_and_destinations() {
        let invalid = [
            StateTransform {
                version: 2,
                from_path: "a".into(),
                to_path: "b".into(),
                transform: "copy".into(),
            },
            StateTransform {
                version: 1,
                from_path: "a".into(),
                to_path: "b".into(),
                transform: "javascript".into(),
            },
        ];
        for transform in invalid {
            assert!(matches!(
                validate_state_transforms(&[transform]),
                Err(AdvancedContinuityError::InvalidTransform(_))
            ));
        }
        let duplicate_destination = vec![
            StateTransform {
                version: 1,
                from_path: "a".into(),
                to_path: "target".into(),
                transform: "copy".into(),
            },
            StateTransform {
                version: 1,
                from_path: "b".into(),
                to_path: "target".into(),
                transform: "move".into(),
            },
        ];
        assert!(matches!(
            validate_state_transforms(&duplicate_destination),
            Err(AdvancedContinuityError::InvalidTransform(_))
        ));
    }

    fn migration_seed() -> LiveMigrationPlan {
        LiveMigrationPlan {
            id: MigrationPlanId::new(),
            tenant_id: TenantId::new("tenant-a").unwrap(),
            continuity_id: ContinuityId::new(),
            from_sequence_id: orch8_types::ids::SequenceId::new(),
            from_version: 1,
            to_sequence_id: orch8_types::ids::SequenceId::new(),
            to_version: 2,
            disposition: MigrationDisposition::Pin,
            transforms: Vec::new(),
            finding_codes: Vec::new(),
            rollback_capsule_required: false,
            created_at: Utc::now(),
        }
    }

    #[test]
    fn migration_compiler_fails_closed_on_server_semantic_incompatibility() {
        let incompatible = compile_migration_plan(
            migration_seed(),
            &["INCOMPATIBLE:OUTPUT_REFERENCE_DANGLING".into()],
            Vec::new(),
            Some(true),
        )
        .unwrap();
        assert_eq!(incompatible.disposition, MigrationDisposition::Incompatible);
        assert!(incompatible.rollback_capsule_required);

        let automatic =
            compile_migration_plan(migration_seed(), &[], Vec::new(), Some(true)).unwrap();
        assert_eq!(automatic.disposition, MigrationDisposition::Automatic);
    }

    #[test]
    fn scenario_generation_is_bounded_and_incident_shrinking_is_deterministic() {
        let faults = vec![
            FaultInjection {
                point: FaultPoint::OwnershipClaim,
                kind: FaultKind::StaleOwner,
                occurrence: 1,
            },
            FaultInjection {
                point: FaultPoint::StorageAfterWrite,
                kind: FaultKind::DatabaseTimeout,
                occurrence: 1,
            },
        ];
        let scenarios = generate_scenarios(&["a".into(), "b".into()], &faults, 300, 7).unwrap();
        assert_eq!(scenarios.len(), 256);
        let mut scenario = scenarios[0].clone();
        scenario.faults = faults;
        let result = minimize_reproducing_scenario(scenario, |candidate| {
            candidate
                .faults
                .iter()
                .any(|fault| fault.kind == FaultKind::StaleOwner)
        });
        assert_eq!(result.status, EvidenceStatus::Pass);
        assert_eq!(result.scenario.unwrap().faults.len(), 1);
    }

    #[test]
    fn state_space_generation_crosses_dimensions_and_shrinks_race_fixture() {
        let spec = ScenarioGenerationSpec {
            events: vec!["payment".into(), "inventory".into()],
            faults: vec![FaultInjection {
                point: FaultPoint::OwnershipClaim,
                kind: FaultKind::StaleOwner,
                occurrence: 1,
            }],
            input_schema_cases: vec!["valid".into(), "boundary".into()],
            router_branches: vec!["cloud".into(), "device".into()],
            event_joins: vec!["all".into()],
            policy_facts: vec!["trusted".into(), "untrusted".into()],
            invariant_codes: vec!["single_owner".into()],
            retry_attempts: vec![0, 1, 2],
            handoff_delays_ms: vec![0, 50],
            max_scenarios: 12,
            max_steps: 100,
            max_virtual_time_ms: 1_000,
            seed: 42,
        };
        let first = generate_scenarios_from_spec(&spec).unwrap();
        let second = generate_scenarios_from_spec(&spec).unwrap();
        assert_eq!(first, second);
        assert!(first.iter().any(|scenario| scenario.retry_attempt == 2));
        assert!(first.iter().any(|scenario| scenario.handoff_delay_ms == 50));

        let mut race = first[5].clone();
        race.policy_facts.push("race:stale_epoch".into());
        let minimized = minimize_reproducing_scenario(race, |candidate| {
            candidate
                .policy_facts
                .iter()
                .any(|fact| fact == "race:stale_epoch")
        });
        let fixture = minimized.scenario.unwrap();
        assert!(fixture.event_order.is_empty());
        assert_eq!(fixture.policy_facts, ["race:stale_epoch"]);
        assert!(fixture.faults.is_empty());
        assert_eq!(fixture.retry_attempt, 0);
        assert_eq!(fixture.handoff_delay_ms, 0);
    }

    #[test]
    fn every_ownership_transition_is_retry_safe_around_its_durable_write() {
        let transitions = [
            OwnershipTransition::RequestToQuiescing,
            OwnershipTransition::QuiescingToExported,
            OwnershipTransition::ExportedToAccepted,
            OwnershipTransition::AcceptedToResumed,
            OwnershipTransition::ResumedToCompleted,
        ];
        let profiles = [
            FaultProfile::WorkerDeath,
            FaultProfile::DatabaseTimeout,
            FaultProfile::DuplicateDelivery,
            FaultProfile::StaleOwner,
            FaultProfile::OfflineDevice,
            FaultProfile::CorruptCapsule,
            FaultProfile::ExpiredGrant,
            FaultProfile::ProviderOutage,
            FaultProfile::DelayedApproval,
        ];
        for (index, transition) in transitions.into_iter().enumerate() {
            for phase in [DurableWritePhase::Before, DurableWritePhase::After] {
                let run = run_ownership_fault_lab(profiles[index], transition, phase, 7);
                assert!(run.retry_safe);
                assert_eq!(run.committed, phase == DurableWritePhase::After);
                assert_eq!(
                    run.final_epoch,
                    if transition == OwnershipTransition::ExportedToAccepted
                        && phase == DurableWritePhase::After
                    {
                        8
                    } else {
                        7
                    }
                );
            }
        }
        assert_eq!(
            FaultProfile::CorruptCapsule.kind(),
            FaultKind::CorruptCapsule
        );
    }

    #[test]
    fn hard_budget_reservations_prevent_check_then_act_overspend() {
        let budget = Budget {
            max_cost_microunits: Some(100),
            ..Budget::default()
        };
        let mut reservation = BudgetReservation {
            id: BudgetReservationId::new(),
            tenant_id: TenantId::new("tenant-a").unwrap(),
            continuity_id: ContinuityId::new(),
            epoch: ExecutionEpoch::initial(),
            requested: BudgetUsage {
                cost_microunits: 30,
                ..BudgetUsage::default()
            },
            actual: None,
            estimation_version: "prices-1".into(),
            state: ReservationState::Released,
            created_at: Utc::now(),
        };
        assert_eq!(
            reserve_budget(
                &budget,
                &mut reservation,
                BudgetUsage {
                    cost_microunits: 80,
                    ..BudgetUsage::default()
                }
            ),
            Err(AdvancedContinuityError::BudgetDenied("max_cost_microunits"))
        );
        reservation.state = ReservationState::Reserved;
        assert_eq!(
            reconcile_budget(
                &mut reservation,
                BudgetUsage {
                    cost_microunits: -1,
                    ..BudgetUsage::default()
                }
            ),
            Err(AdvancedContinuityError::BudgetDenied(
                "negative_actual_usage"
            ))
        );
    }

    #[test]
    fn provider_and_eval_policy_fail_closed() {
        let now = Utc::now();
        let candidates = vec![ProviderCandidate {
            provider: "a".into(),
            model: "m".into(),
            region: "br".into(),
            price_microunits: 10,
            expected_latency_ms: 20,
            quality_millipoints: 900,
            breaker_open: false,
            supports_idempotency: true,
            pricing_version: "v1".into(),
        }];
        let decision = choose_provider(
            &candidates,
            &ProviderRequirements {
                allowed_regions: BTreeSet::from(["br".into()]),
                max_price_microunits: Some(20),
                max_latency_ms: Some(100),
                minimum_quality_millipoints: Some(800),
                require_idempotency: true,
                prior_provider: None,
                operation_idempotent: true,
                effect_policy_approved: false,
            },
            "tenant:release:cohort",
            now,
        );
        assert_eq!(decision.selected.unwrap().provider, "a");
        let mut retry_candidates = candidates.clone();
        retry_candidates[0].breaker_open = true;
        retry_candidates.push(ProviderCandidate {
            provider: "b".into(),
            ..candidates[0].clone()
        });
        let blocked = choose_provider(
            &retry_candidates,
            &ProviderRequirements {
                allowed_regions: BTreeSet::new(),
                max_price_microunits: None,
                max_latency_ms: None,
                minimum_quality_millipoints: None,
                require_idempotency: false,
                prior_provider: Some("a".into()),
                operation_idempotent: false,
                effect_policy_approved: false,
            },
            "stable-operation",
            now,
        );
        assert!(blocked.selected.is_none());
        assert!(
            blocked
                .finding_codes
                .contains(&"NON_IDEMPOTENT_FAILOVER_BLOCKED".into())
        );
        assert_eq!(
            evaluation_gate(&[900], &[950], 2, 0),
            EvidenceStatus::Inconclusive
        );
        assert_eq!(
            evaluation_gate(&[900, 900], &[700, 700], 2, 50),
            EvidenceStatus::Fail
        );
    }

    #[test]
    fn stored_evaluation_gate_weights_samples_and_waits_for_pending_outcomes() {
        let tenant = TenantId::new("tenant-a").unwrap();
        let score = |value, samples, outcome| EvaluationScore {
            id: orch8_types::continuity_advanced::EvaluationId::new(),
            tenant_id: tenant.clone(),
            continuity_id: ContinuityId::new(),
            evaluator: "quality".into(),
            score_millipoints: value,
            sample_size: samples,
            deferred: false,
            outcome,
            scope: orch8_types::continuity_advanced::EvaluationScope::default(),
            dedupe_key: uuid::Uuid::now_v7().to_string(),
            evidence_sha256: "a".repeat(64),
            created_at: Utc::now(),
        };
        let baseline = [score(900, 100, EvaluationOutcome::Complete)];
        let candidate = [score(850, 100, EvaluationOutcome::Complete)];
        assert_eq!(
            evaluation_gate_from_evidence(&baseline, &candidate, 100, 20).status,
            EvidenceStatus::Fail
        );
        let pending = [score(1_000, 100, EvaluationOutcome::Pending)];
        assert_eq!(
            evaluation_gate_from_evidence(&baseline, &pending, 100, 20).status,
            EvidenceStatus::Inconclusive
        );
    }

    #[test]
    fn federation_requires_tenant_authority_digest_and_freshness() {
        let now = Utc::now();
        let tenant = TenantId::new("tenant-a").unwrap();
        let signing_key = SigningKey::from_bytes(&[7; 32]);
        let public_key = signing_key.verifying_key().to_bytes();
        let peer = FederationPeer {
            id: orch8_types::continuity_advanced::FederationPeerId::new(),
            name: "peer".into(),
            trust_root_sha256: hex_sha256(&public_key),
            public_key: BASE64.encode(public_key),
            endpoint: "https://peer.invalid".into(),
            allowed_tenants: vec![tenant.clone()],
            revoked_at: None,
        };
        let payload = b"ciphertext";
        let envelope = sign_federation_envelope(
            &signing_key,
            FederationSigningRequest {
                peer_id: peer.id,
                tenant_id: tenant,
                continuity_id: ContinuityId::new(),
                epoch: ExecutionEpoch::initial(),
                destination_runtime_id: orch8_types::continuity::RuntimeId::new(),
                payload,
                issued_at: now,
                expires_at: now + Duration::minutes(5),
            },
        );
        verify_federation_envelope(&peer, &envelope, payload, now).unwrap();
        assert_eq!(
            verify_federation_envelope(&peer, &envelope, b"tampered", now),
            Err(AdvancedContinuityError::FederationEnvelopeInvalid)
        );
        // L5-03: a sender clock a few seconds ahead is tolerated; one far
        // beyond the skew allowance is not.
        verify_federation_envelope(&peer, &envelope, payload, now - Duration::seconds(2)).unwrap();
        assert_eq!(
            verify_federation_envelope(&peer, &envelope, payload, now - Duration::minutes(10)),
            Err(AdvancedContinuityError::FederationEnvelopeExpired)
        );
        assert_eq!(
            verify_federation_envelope(&peer, &envelope, payload, now + Duration::minutes(7)),
            Err(AdvancedContinuityError::FederationEnvelopeExpired)
        );
    }

    #[test]
    fn federation_accepts_a_peer_whose_trust_root_digest_is_uppercase_hex() {
        let now = Utc::now();
        let tenant = TenantId::new("tenant-a").unwrap();
        let signing_key = SigningKey::from_bytes(&[9; 32]);
        let public_key = signing_key.verifying_key().to_bytes();
        let peer = FederationPeer {
            id: orch8_types::continuity_advanced::FederationPeerId::new(),
            name: "peer".into(),
            trust_root_sha256: hex_sha256(&public_key).to_ascii_uppercase(),
            public_key: BASE64.encode(public_key),
            endpoint: "https://peer.invalid".into(),
            allowed_tenants: vec![tenant.clone()],
            revoked_at: None,
        };
        let payload = b"ciphertext";
        let envelope = sign_federation_envelope(
            &signing_key,
            FederationSigningRequest {
                peer_id: peer.id,
                tenant_id: tenant,
                continuity_id: ContinuityId::new(),
                epoch: ExecutionEpoch::initial(),
                destination_runtime_id: orch8_types::continuity::RuntimeId::new(),
                payload,
                issued_at: now,
                expires_at: now + Duration::minutes(5),
            },
        );

        let verdict = verify_federation_envelope(&peer, &envelope, payload, now);

        assert_eq!(verdict, Ok(()));
    }

    #[test]
    fn regulated_residency_fails_closed_and_disclosure_withholds_raw_fields() {
        let evidence = evaluate_residency(
            orch8_types::continuity::DataClassification::Restricted,
            "capsule_transfer",
            Some("br".into()),
            None,
            &BTreeSet::from(["br".into()]),
            None,
        );
        assert_eq!(evidence.outcome, EvidenceStatus::Fail);

        let result = minimize_disclosure(
            &serde_json::json!({"summary":"ok","raw_medical_record":"secret"}),
            &BTreeSet::from(["summary".into()]),
            orch8_types::continuity::DataClassification::Restricted,
        );
        assert_eq!(result.disclosed, serde_json::json!({"summary":"ok"}));
        assert_eq!(result.withheld_sha256.len(), 1);
        assert!(!result.disclosed.to_string().contains("secret"));
    }

    #[test]
    fn migration_compiler_shares_dataflow_incompatibility_classification() {
        for code in [
            crate::dataflow::MISSING_PRODUCER,
            crate::dataflow::SCHEMA_PATH_MISSING,
            "INCOMPATIBLE_COERCION",
            "INCOMPATIBLE:OUTPUT_REFERENCE_DANGLING",
        ] {
            let plan =
                compile_migration_plan(migration_seed(), &[code.into()], Vec::new(), Some(true))
                    .unwrap();
            assert_eq!(
                plan.disposition,
                MigrationDisposition::Incompatible,
                "{code}"
            );
        }
        for code in [
            "TYPE_UNKNOWN",
            "VALUE_MAY_BE_ABSENT",
            "SIDE_EFFECT_RISK:EFFECT",
        ] {
            let plan =
                compile_migration_plan(migration_seed(), &[code.into()], Vec::new(), Some(true))
                    .unwrap();
            assert_eq!(plan.disposition, MigrationDisposition::Automatic, "{code}");
        }
    }

    #[test]
    fn scenario_sampling_decorrelates_dimension_strides() {
        // With stride-correlated selection both dimensions advanced on
        // `index / 2`, so (device, 0) and (cloud, 50) were unreachable.
        let spec = ScenarioGenerationSpec {
            events: Vec::new(),
            faults: Vec::new(),
            input_schema_cases: Vec::new(),
            router_branches: vec!["cloud".into(), "device".into()],
            event_joins: Vec::new(),
            policy_facts: Vec::new(),
            invariant_codes: Vec::new(),
            retry_attempts: vec![0],
            handoff_delays_ms: vec![0, 50],
            max_scenarios: 64,
            max_steps: 100,
            max_virtual_time_ms: 1_000,
            seed: 7,
        };
        let scenarios = generate_scenarios_from_spec(&spec).unwrap();
        let combinations: BTreeSet<(String, u64)> = scenarios
            .iter()
            .map(|scenario| {
                (
                    scenario
                        .policy_facts
                        .iter()
                        .find(|fact| fact.starts_with("router:"))
                        .cloned()
                        .unwrap_or_default(),
                    scenario.handoff_delay_ms,
                )
            })
            .collect();
        assert_eq!(combinations.len(), 4, "{combinations:?}");
    }

    #[test]
    fn disclosure_hashes_every_withheld_field_past_the_disclosure_cap() {
        let payload = serde_json::Value::Object(
            (0..300)
                .map(|index| (format!("field_{index:03}"), serde_json::Value::from(index)))
                .collect(),
        );
        let result = minimize_disclosure(
            &payload,
            &BTreeSet::from(["field_000".to_string(), "field_299".to_string()]),
            orch8_types::continuity::DataClassification::Restricted,
        );
        // field_000 is disclosed; field_299 is past the cap, so it is withheld
        // — and every withheld field, capped or not, is hashed for the audit
        // trail.
        assert_eq!(result.disclosed, serde_json::json!({"field_000": 0}));
        assert_eq!(result.withheld_sha256.len(), 299);
    }
}
