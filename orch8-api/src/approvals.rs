//! `GET /approvals` — list instances waiting on human-in-the-loop review.
//!
//! Walks `Storage::list_waiting_with_trees` and maps each (instance, node)
//! pair to an `ApprovalItem` iff the matching step has `wait_for_input`.

use std::collections::HashMap;

use axum::extract::{Query, State};
use axum::response::IntoResponse;
use axum::routing::get;
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use orch8_types::execution::ExecutionNode;
use orch8_types::filter::{InstanceFilter, Pagination};
use orch8_types::ids::{BlockId, InstanceId, SequenceId};
use orch8_types::instance::{InstanceState, TaskInstance};
use orch8_types::sequence::{HumanChoice, SequenceDefinition};

use crate::AppState;
use crate::error::ApiError;

pub fn routes() -> Router<AppState> {
    Router::new().route("/approvals", get(list_approvals))
}

#[derive(Deserialize)]
pub(crate) struct ListApprovalsQuery {
    tenant_id: Option<String>,
    namespace: Option<String>,
    execution_id: Option<InstanceId>,
    #[serde(default)]
    offset: u64,
    #[serde(default = "default_limit")]
    limit: u32,
}

const fn default_limit() -> u32 {
    100
}

#[derive(Serialize, ToSchema)]
pub(crate) struct ApprovalItem {
    pub instance_id: InstanceId,
    pub tenant_id: String,
    pub namespace: String,
    pub sequence_id: SequenceId,
    pub sequence_name: String,
    pub block_id: BlockId,
    pub prompt: String,
    pub choices: Vec<HumanChoice>,
    pub store_as: Option<String>,
    pub timeout_seconds: Option<u64>,
    pub escalation_handler: Option<String>,
    pub waiting_since: DateTime<Utc>,
    pub deadline: Option<DateTime<Utc>>,
    pub metadata: serde_json::Value,
    pub allow_comment: bool,
}

#[derive(Serialize, ToSchema)]
pub(crate) struct ApprovalsResponse {
    pub items: Vec<ApprovalItem>,
    pub total: u64,
    /// Number of waiting instances scanned, which can differ from item count.
    pub scanned_count: u64,
    /// Next waiting-instance offset; null confirms the end of this scan.
    pub next_offset: Option<u64>,
    /// Present only for an exact execution lookup.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub execution_id: Option<InstanceId>,
}

async fn next_approval_offset(
    state: &AppState,
    filter: &InstanceFilter,
    pagination: &Pagination,
    scanned_count: u64,
) -> Result<Option<u64>, ApiError> {
    let next_offset = if pagination.limit > 0 && scanned_count == u64::from(pagination.limit) {
        let offset = pagination
            .offset
            .checked_add(scanned_count)
            .ok_or_else(|| {
                ApiError::InvalidArgument("Approval pagination offset overflow".into())
            })?;
        let lookahead = state
            .storage
            .list_waiting_with_trees(
                filter,
                &Pagination {
                    offset,
                    limit: 1,
                    sort_ascending: false,
                },
            )
            .await
            .map_err(|e| ApiError::from_storage(e, "instances"))?;
        (!lookahead.is_empty()).then_some(offset)
    } else {
        None
    };
    Ok(next_offset)
}

async fn exact_waiting_execution(
    state: &AppState,
    filter: &InstanceFilter,
    pagination: &Pagination,
    execution_id: InstanceId,
) -> Result<Option<(TaskInstance, Vec<ExecutionNode>)>, ApiError> {
    let tenant = filter.tenant_id.as_ref().ok_or_else(|| {
        ApiError::InvalidArgument("An exact approval lookup requires a tenant".into())
    })?;
    if pagination.offset != 0 || pagination.limit == 0 {
        return Err(ApiError::InvalidArgument(
            "An exact approval lookup starts at offset zero with a positive limit".into(),
        ));
    }
    let instance = state
        .storage
        .get_instance(execution_id)
        .await
        .map_err(|error| ApiError::from_storage(error, "instances"))?;
    if let Some(instance) = instance.filter(|instance| {
        instance.id == execution_id
            && &instance.tenant_id == tenant
            && filter
                .namespace
                .as_ref()
                .is_none_or(|namespace| &instance.namespace == namespace)
            && instance.state == InstanceState::Waiting
    }) {
        let tree = state
            .storage
            .get_execution_tree(execution_id)
            .await
            .map_err(|error| ApiError::from_storage(error, "execution tree"))?;
        Ok(Some((instance, tree)))
    } else {
        Ok(None)
    }
}

pub(crate) async fn list_approvals(
    State(state): State<AppState>,
    tenant_ctx: crate::auth::OptionalTenant,
    Query(params): Query<ListApprovalsQuery>,
) -> Result<impl IntoResponse, ApiError> {
    // Tenant scoping: prefer the header-injected tenant, fall back to query param.
    let tenant_from_ctx = tenant_ctx
        .as_ref()
        .map(|axum::Extension(ctx)| ctx.tenant_id.clone());
    let filter = InstanceFilter {
        tenant_id: tenant_from_ctx.or_else(|| {
            params
                .tenant_id
                .clone()
                .map(orch8_types::ids::TenantId::unchecked)
        }),
        namespace: params
            .namespace
            .clone()
            .map(orch8_types::ids::Namespace::new),
        ..InstanceFilter::default()
    };
    let page_limit = params.limit.min(1000);
    let pagination = Pagination {
        offset: params.offset,
        limit: page_limit,
        sort_ascending: false,
    };

    let pairs = if let Some(execution_id) = params.execution_id {
        exact_waiting_execution(&state, &filter, &pagination, execution_id)
            .await?
            .into_iter()
            .collect()
    } else {
        state
            .storage
            .list_waiting_with_trees(&filter, &pagination)
            .await
            .map_err(|error| ApiError::from_storage(error, "instances"))?
    };

    let scanned_count = pairs.len() as u64;
    let next_offset = if params.execution_id.is_some() {
        None
    } else {
        next_approval_offset(&state, &filter, &pagination, scanned_count).await?
    };

    // Batch-fetch sequences and completed blocks together for both lookup modes.
    let sequence_ids: Vec<_> = pairs
        .iter()
        .map(|(instance, _)| instance.sequence_id)
        .collect::<std::collections::HashSet<_>>()
        .into_iter()
        .collect();
    let instance_ids: Vec<_> = pairs.iter().map(|(instance, _)| instance.id).collect();
    let (sequences, completed) = tokio::join!(
        state.storage.get_sequences(&sequence_ids),
        state.storage.get_completed_block_ids_batch(&instance_ids),
    );
    let exact = params.execution_id.is_some();
    let sequences = match sequences {
        Ok(rows) => rows,
        Err(error) if exact => return Err(ApiError::from_storage(error, "sequences")),
        Err(error) => {
            tracing::warn!(%error, "approvals: failed to batch fetch sequences");
            Vec::new()
        }
    };
    let sequences_map: HashMap<_, _> = sequences.into_iter().map(|seq| (seq.id, seq)).collect();
    let completed_map = match completed {
        Ok(map) => map,
        Err(error) if exact => return Err(ApiError::from_storage(error, "completed blocks")),
        Err(error) => {
            tracing::warn!(%error, "approvals: failed to batch fetch completed blocks");
            HashMap::new()
        }
    };

    let items = build_approval_items(pairs, &sequences_map, &completed_map, exact)?;
    let total = items.len() as u64;
    Ok(Json(ApprovalsResponse {
        items,
        total,
        scanned_count,
        next_offset,
        execution_id: params.execution_id,
    }))
}

fn build_approval_items(
    pairs: Vec<(TaskInstance, Vec<ExecutionNode>)>,
    sequences: &HashMap<SequenceId, SequenceDefinition>,
    completed: &HashMap<InstanceId, Vec<BlockId>>,
    exact: bool,
) -> Result<Vec<ApprovalItem>, ApiError> {
    let mut items = Vec::new();
    for (instance, tree) in pairs {
        let Some(seq) = sequences.get(&instance.sequence_id) else {
            if exact {
                return Err(ApiError::Internal(
                    "Approval sequence could not be read".into(),
                ));
            }
            continue;
        };

        if exact && seq.tenant_id != instance.tenant_id {
            return Err(ApiError::Internal(
                "Approval sequence scope could not be verified".into(),
            ));
        }

        if tree.is_empty() {
            let completed = completed.get(&instance.id).map_or(&[][..], Vec::as_slice);
            items.extend(flat_approval_item(&instance, seq, completed));
        } else {
            for node in &tree {
                if let Some(item) = try_build_item(&instance, node, seq) {
                    items.push(item);
                }
            }
        }
    }

    Ok(items)
}

fn default_yes_no_choices() -> Vec<HumanChoice> {
    vec![
        HumanChoice {
            label: "Yes".into(),
            value: "yes".into(),
        },
        HumanChoice {
            label: "No".into(),
            value: "no".into(),
        },
    ]
}

/// A flat run can wait on a worker before it reaches a later human gate.
pub(crate) fn flat_approval_item(
    instance: &TaskInstance,
    sequence: &SequenceDefinition,
    completed: &[BlockId],
) -> Option<ApprovalItem> {
    let current = instance.context.runtime.current_step.as_ref();
    // A worker output can be durable while the instance still points at the
    // worker step. Use that identity when available and retain the first
    // unfinished step fallback for legacy snapshots.
    let step = sequence
        .blocks
        .iter()
        .map_while(|block| match block {
            orch8_types::sequence::BlockDefinition::Step(step) => Some(step),
            _ => None,
        })
        .find(|step| match current {
            Some(current) => current == &step.id,
            None => !completed.contains(&step.id),
        })?;
    if completed.contains(&step.id) {
        return None;
    }
    step.wait_for_input
        .as_ref()
        .map(|human| build_item_from_step(instance, step, human, sequence))
}

fn build_item_from_step(
    instance: &orch8_types::instance::TaskInstance,
    step_def: &orch8_types::sequence::StepDef,
    human_def: &orch8_types::sequence::HumanInputDef,
    sequence: &orch8_types::sequence::SequenceDefinition,
) -> ApprovalItem {
    let choices = human_def
        .choices
        .clone()
        .unwrap_or_else(default_yes_no_choices);

    let waiting_since = instance.updated_at;
    let timeout_seconds = human_def.timeout.map(|d| d.as_secs());
    let deadline = human_def.timeout.map(|d| {
        waiting_since
            + chrono::Duration::from_std(d).unwrap_or_else(|_| chrono::Duration::days(365))
    });

    ApprovalItem {
        instance_id: instance.id,
        tenant_id: instance.tenant_id.as_str().to_owned(),
        namespace: instance.namespace.as_str().to_owned(),
        sequence_id: instance.sequence_id,
        sequence_name: sequence.name.clone(),
        block_id: step_def.id.clone(),
        prompt: human_def.prompt.clone(),
        choices,
        store_as: human_def.store_as.clone(),
        timeout_seconds,
        escalation_handler: human_def.escalation_handler.clone(),
        waiting_since,
        deadline,
        metadata: instance.metadata.clone(),
        allow_comment: human_def.allow_comment,
    }
}

/// Build an `ApprovalItem` if this (instance, node) pair represents a step
/// currently paused on `wait_for_input`. Returns None otherwise.
pub(crate) fn try_build_item(
    instance: &orch8_types::instance::TaskInstance,
    node: &orch8_types::execution::ExecutionNode,
    sequence: &orch8_types::sequence::SequenceDefinition,
) -> Option<ApprovalItem> {
    use orch8_types::execution::NodeState;

    if node.state != NodeState::Waiting {
        return None;
    }

    let step = find_step_by_id(sequence, &node.block_id)?;
    let human_def = step.wait_for_input.as_ref()?;

    let choices = human_def
        .choices
        .clone()
        .unwrap_or_else(default_yes_no_choices);

    let waiting_since = node.started_at?;
    let timeout_seconds = human_def.timeout.map(|d| d.as_secs());
    let deadline = human_def.timeout.map(|d| {
        waiting_since
            + chrono::Duration::from_std(d).unwrap_or_else(|_| chrono::Duration::days(365))
    });

    Some(ApprovalItem {
        instance_id: instance.id,
        tenant_id: instance.tenant_id.as_str().to_owned(),
        namespace: instance.namespace.as_str().to_owned(),
        sequence_id: instance.sequence_id,
        sequence_name: sequence.name.clone(),
        block_id: node.block_id.clone(),
        prompt: human_def.prompt.clone(),
        choices,
        store_as: human_def.store_as.clone(),
        timeout_seconds,
        escalation_handler: human_def.escalation_handler.clone(),
        waiting_since,
        deadline,
        metadata: instance.metadata.clone(),
        allow_comment: human_def.allow_comment,
    })
}

/// Depth-first search over all steps in a sequence's block tree.
pub(crate) fn find_step_by_id<'a>(
    seq: &'a orch8_types::sequence::SequenceDefinition,
    block_id: &orch8_types::ids::BlockId,
) -> Option<&'a orch8_types::sequence::StepDef> {
    walk_blocks(&seq.blocks, block_id)
}

fn walk_blocks<'a>(
    blocks: &'a [orch8_types::sequence::BlockDefinition],
    block_id: &orch8_types::ids::BlockId,
) -> Option<&'a orch8_types::sequence::StepDef> {
    use orch8_types::sequence::BlockDefinition;
    for block in blocks {
        let hit = match block {
            BlockDefinition::Step(s) => {
                if &s.id == block_id {
                    Some(s.as_ref())
                } else {
                    None
                }
            }
            BlockDefinition::Parallel(p) => {
                let mut found = None;
                for branch in &p.branches {
                    if let Some(s) = walk_blocks(branch, block_id) {
                        found = Some(s);
                        break;
                    }
                }
                found
            }
            BlockDefinition::Race(r) => {
                let mut found = None;
                for branch in &r.branches {
                    if let Some(s) = walk_blocks(branch, block_id) {
                        found = Some(s);
                        break;
                    }
                }
                found
            }
            BlockDefinition::Loop(l) => walk_blocks(&l.body, block_id),
            BlockDefinition::ForEach(f) => walk_blocks(&f.body, block_id),
            BlockDefinition::Router(r) => {
                let mut found = None;
                for route in &r.routes {
                    if let Some(s) = walk_blocks(&route.blocks, block_id) {
                        found = Some(s);
                        break;
                    }
                }
                if found.is_none()
                    && let Some(default) = r.default.as_ref()
                {
                    found = walk_blocks(default, block_id);
                }
                found
            }
            BlockDefinition::TryCatch(t) => {
                let mut found = walk_blocks(&t.try_block, block_id);
                if found.is_none() {
                    found = walk_blocks(&t.catch_block, block_id);
                }
                if found.is_none()
                    && let Some(finally) = t.finally_block.as_ref()
                {
                    found = walk_blocks(finally, block_id);
                }
                found
            }
            BlockDefinition::SubSequence(_) => None,
            BlockDefinition::ABSplit(ab) => {
                let mut found = None;
                for variant in &ab.variants {
                    if let Some(s) = walk_blocks(&variant.blocks, block_id) {
                        found = Some(s);
                        break;
                    }
                }
                found
            }
            BlockDefinition::CancellationScope(cs) => walk_blocks(&cs.blocks, block_id),
            BlockDefinition::Saga(saga) => {
                let mut found = None;
                for step in &saga.steps {
                    found = walk_blocks(std::slice::from_ref(step.action.as_ref()), block_id);
                    if found.is_some() {
                        break;
                    }
                    if let Some(comp) = &step.compensation {
                        found = walk_blocks(std::slice::from_ref(comp.as_ref()), block_id);
                        if found.is_some() {
                            break;
                        }
                    }
                }
                found
            }
        };
        if let Some(step) = hit {
            return Some(step);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use orch8_types::context::ExecutionContext;
    use orch8_types::execution::{BlockType, ExecutionNode, NodeState};
    use orch8_types::ids::{ExecutionNodeId, InstanceId, Namespace, SequenceId, TenantId};
    use orch8_types::instance::{InstanceState, Priority, TaskInstance};
    use orch8_types::sequence::{
        BlockDefinition, HumanInputDef, SequenceDefinition, SequenceStatus, StepDef,
    };
    use std::time::Duration;

    fn make_step(id: &str, wait_for_input: Option<HumanInputDef>) -> StepDef {
        StepDef {
            id: BlockId::new(id),
            handler: "human_review".into(),
            params: serde_json::Value::Null,
            delay: None,
            retry: None,
            timeout: None,
            rate_limit_key: None,
            rate_budget: None,
            placement: None,
            send_window: None,
            context_access: None,
            cancellable: true,
            wait_for_input,
            queue_name: None,
            deadline: None,
            on_deadline_breach: None,
            fallback_handler: None,
            cache_key: None,
            output_schema: None,
            when: None,
            compensation: None,
        }
    }

    fn make_sequence(step: StepDef) -> SequenceDefinition {
        SequenceDefinition {
            embed: None,
            sub_tenant: None,
            schema: None,
            schema_version: orch8_types::sequence::SEQUENCE_SCHEMA_VERSION,
            id: SequenceId::new(),
            tenant_id: TenantId::unchecked("t1"),
            namespace: Namespace::new("default"),
            name: "test-seq".into(),
            version: 1,
            deprecated: false,
            status: SequenceStatus::default(),
            blocks: vec![BlockDefinition::Step(Box::new(step))],
            interceptors: None,
            input_schema: None,
            sla: None,
            on_failure: None,
            on_cancel: None,
            placement: None,
            created_at: Utc::now(),
        }
    }

    fn make_instance(sequence_id: SequenceId) -> TaskInstance {
        let now = Utc::now();
        TaskInstance {
            claimed_at: None,
            sub_tenant: None,
            id: InstanceId::new(),
            sequence_id,
            tenant_id: TenantId::unchecked("t1"),
            namespace: Namespace::new("default"),
            state: InstanceState::Waiting,
            next_fire_at: None,
            priority: Priority::Normal,
            timezone: "UTC".into(),
            metadata: serde_json::json!({"k": "v"}),
            context: ExecutionContext::default(),
            concurrency_key: None,
            max_concurrency: None,
            idempotency_key: None,
            session_id: None,
            parent_instance_id: None,
            budget: None,
            created_at: now,
            updated_at: now,
        }
    }

    fn make_node(instance_id: InstanceId, block_id: &str, state: NodeState) -> ExecutionNode {
        ExecutionNode {
            id: ExecutionNodeId::new(),
            instance_id,
            block_id: BlockId::new(block_id),
            parent_id: None,
            block_type: BlockType::Step,
            branch_index: None,
            state,
            started_at: Some(Utc::now()),
            completed_at: None,
        }
    }

    #[test]
    fn flat_approval_waits_for_the_scheduler_to_reach_the_gate() {
        let human = HumanInputDef {
            prompt: "approve?".into(),
            timeout: None,
            escalation_handler: None,
            choices: None,
            store_as: None,
            allow_comment: false,
            auto_decide: None,
        };
        let mut sequence = make_sequence(make_step("review", Some(human)));
        sequence.blocks.insert(
            0,
            BlockDefinition::Step(Box::new(make_step("worker", None))),
        );
        let mut instance = make_instance(sequence.id);
        let worker = BlockId::new("worker");
        let review = BlockId::new("review");
        assert!(flat_approval_item(&instance, &sequence, &[]).is_none());

        instance.context.runtime.current_step = Some(worker.clone());
        let completed = [worker];
        assert!(flat_approval_item(&instance, &sequence, &completed).is_none());

        instance.context.runtime.current_step = Some(review.clone());
        let item = flat_approval_item(&instance, &sequence, &completed).unwrap();
        assert_eq!(item.block_id, review);
        assert!(flat_approval_item(&instance, &sequence, &[review]).is_none());
    }

    #[test]
    fn try_build_item_yields_default_yesno_choices_when_none() {
        let human = HumanInputDef {
            prompt: "approve?".into(),
            timeout: None,
            escalation_handler: None,
            choices: None,
            store_as: None,
            allow_comment: false,
            auto_decide: None,
        };
        let step = make_step("review", Some(human));
        let seq = make_sequence(step);
        let inst = make_instance(seq.id);
        let node = make_node(inst.id, "review", NodeState::Waiting);

        let item = try_build_item(&inst, &node, &seq).expect("should build item");
        assert_eq!(item.choices.len(), 2);
        assert_eq!(item.choices[0].label, "Yes");
        assert_eq!(item.choices[0].value, "yes");
        assert_eq!(item.choices[1].label, "No");
        assert_eq!(item.choices[1].value, "no");
    }

    #[test]
    fn try_build_item_returns_none_when_step_has_no_wait_for_input() {
        let step = make_step("review", None);
        let seq = make_sequence(step);
        let inst = make_instance(seq.id);
        let node = make_node(inst.id, "review", NodeState::Waiting);

        assert!(try_build_item(&inst, &node, &seq).is_none());
    }

    #[test]
    fn try_build_item_returns_none_when_node_is_not_waiting() {
        let human = HumanInputDef {
            prompt: "approve?".into(),
            timeout: None,
            escalation_handler: None,
            choices: None,
            store_as: None,
            allow_comment: false,
            auto_decide: None,
        };
        let step = make_step("review", Some(human));
        let seq = make_sequence(step);
        let inst = make_instance(seq.id);
        let node = make_node(inst.id, "review", NodeState::Running);

        assert!(try_build_item(&inst, &node, &seq).is_none());
    }

    #[test]
    fn try_build_item_honors_author_choices_and_store_as() {
        let choices = vec![
            HumanChoice {
                label: "Approve".into(),
                value: "approve".into(),
            },
            HumanChoice {
                label: "Reject".into(),
                value: "reject".into(),
            },
            HumanChoice {
                label: "Escalate".into(),
                value: "escalate".into(),
            },
        ];
        let human = HumanInputDef {
            prompt: "choose".into(),
            timeout: None,
            escalation_handler: None,
            choices: Some(choices),
            store_as: Some("decision".into()),
            allow_comment: false,
            auto_decide: None,
        };
        let step = make_step("review", Some(human));
        let seq = make_sequence(step);
        let inst = make_instance(seq.id);
        let node = make_node(inst.id, "review", NodeState::Waiting);

        let item = try_build_item(&inst, &node, &seq).expect("should build item");
        assert_eq!(item.choices.len(), 3);
        assert_eq!(item.choices[0].value, "approve");
        assert_eq!(item.choices[1].value, "reject");
        assert_eq!(item.choices[2].value, "escalate");
        assert_eq!(item.store_as.as_deref(), Some("decision"));
    }

    #[test]
    fn try_build_item_computes_deadline_when_timeout_present() {
        let human = HumanInputDef {
            prompt: "approve?".into(),
            timeout: Some(Duration::from_secs(45)),
            escalation_handler: None,
            choices: None,
            store_as: None,
            allow_comment: false,
            auto_decide: None,
        };
        let step = make_step("review", Some(human));
        let seq = make_sequence(step);
        let inst = make_instance(seq.id);
        let node = make_node(inst.id, "review", NodeState::Waiting);
        let started_at = node.started_at.unwrap();

        let item = try_build_item(&inst, &node, &seq).expect("should build item");
        assert_eq!(item.timeout_seconds, Some(45));
        assert_eq!(
            item.deadline,
            Some(started_at + chrono::Duration::seconds(45))
        );
    }
}
