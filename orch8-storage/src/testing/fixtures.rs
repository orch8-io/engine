//! Shared test-data builders (T2 harness H6).
//!
//! One place for the `SequenceDefinition` / `TaskInstance` / `StepDef`
//! literals that test files used to re-declare (`create_sequence` 15 times,
//! `create_instance` 13 times, ...). When a type grows a field, only this
//! file changes.
//!
//! ```ignore
//! use orch8_storage::testing::fixtures::{InstanceBuilder, SequenceBuilder, step};
//! let seq = SequenceBuilder::new("t").step("a", "noop").build();
//! let inst = InstanceBuilder::for_sequence(&seq).due_now().build();
//! storage.create_sequence(&seq).await?;
//! storage.create_instance(&inst).await?;
//! ```

use chrono::{DateTime, Duration, Utc};
use serde_json::{Value, json};

use orch8_types::context::{AuditEntry, ExecutionContext};
use orch8_types::ids::{BlockId, InstanceId, Namespace, SequenceId, TenantId};
use orch8_types::instance::{InstanceState, Priority, TaskInstance};
use orch8_types::sequence::{
    BlockDefinition, RetryPolicy, SEQUENCE_SCHEMA_VERSION, SequenceDefinition, SequenceStatus,
    StepDef,
};
use orch8_types::worker::{WorkerTask, WorkerTaskState};

/// A step with every optional field at its serde default (so `cancellable`
/// is `true`, as in a user-submitted sequence). Mutate the returned value for
/// anything else.
#[must_use]
pub fn step(id: &str, handler: &str) -> StepDef {
    step_with_params(id, handler, json!({}))
}

/// [`step`] with `params`.
#[must_use]
pub fn step_with_params(id: &str, handler: &str, params: Value) -> StepDef {
    StepBuilder::new(id, handler).params(params).build()
}

/// Builder for a step with the same defaults as a submitted workflow.
#[must_use]
pub struct StepBuilder {
    step: StepDef,
}

impl StepBuilder {
    pub fn new(id: &str, handler: &str) -> Self {
        Self {
            step: serde_json::from_value(json!({"id": id, "handler": handler}))
                .expect("minimal StepDef JSON must deserialize"),
        }
    }

    pub fn params(mut self, params: Value) -> Self {
        self.step.params = params;
        self
    }

    pub fn queue(mut self, queue: &str) -> Self {
        self.step.queue_name = Some(queue.into());
        self
    }

    pub fn timeout(mut self, timeout: std::time::Duration) -> Self {
        self.step.timeout = Some(timeout);
        self
    }

    pub fn retry(mut self, retry: RetryPolicy) -> Self {
        self.step.retry = Some(retry);
        self
    }

    pub fn cancellable(mut self, cancellable: bool) -> Self {
        self.step.cancellable = cancellable;
        self
    }

    #[must_use]
    pub fn build(self) -> StepDef {
        self.step
    }
}

/// Builder for execution data. Runtime identity is opt-in; no run is started.
#[must_use]
#[derive(Default)]
pub struct ExecutionContextBuilder {
    context: ExecutionContext,
}

impl ExecutionContextBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    /// Copy the instance context, retaining its run and binding its instance id.
    pub fn for_instance(instance: &TaskInstance) -> Self {
        let mut context = instance.context.clone();
        context.runtime.instance_id = Some(instance.id.to_string());
        Self { context }
    }

    pub fn data(mut self, data: Value) -> Self {
        self.context.data = data;
        self
    }

    pub fn config(mut self, config: Value) -> Self {
        self.context.config = config;
        self
    }

    pub fn run_id(mut self, run_id: &str) -> Self {
        self.context.runtime.run_id = Some(run_id.into());
        self
    }

    pub fn current_step(mut self, block_id: &str) -> Self {
        self.context.runtime.current_step = Some(BlockId::new(block_id));
        self
    }

    pub fn attempt(mut self, attempt: u32) -> Self {
        self.context.runtime.attempt = attempt;
        self
    }

    pub fn audit(mut self, entry: AuditEntry) -> Self {
        self.context.audit.push(entry);
        self
    }

    #[must_use]
    pub fn build(self) -> ExecutionContext {
        self.context
    }
}

/// Builder for a pending worker task. No worker lease or accepted effect is
/// manufactured. The default timestamp is fixed; generated task ids are unique.
#[must_use]
pub struct WorkerTaskBuilder {
    task: WorkerTask,
}

impl WorkerTaskBuilder {
    pub fn new(instance_id: InstanceId, block_id: &str, handler: &str) -> Self {
        let mut context = ExecutionContext::default();
        context.runtime.instance_id = Some(instance_id.to_string());
        Self {
            task: WorkerTask {
                id: uuid::Uuid::now_v7(),
                instance_id,
                block_id: BlockId::new(block_id),
                handler_name: handler.into(),
                queue_name: None,
                requirements: orch8_types::continuity::CapsuleRequirements::default(),
                params: json!({}),
                context: serde_json::to_value(context).expect("ExecutionContext must serialize"),
                attempt: 1,
                timeout_ms: None,
                heartbeat_timeout_secs: None,
                wait_for_callback: false,
                state: WorkerTaskState::Pending,
                worker_id: None,
                claimed_at: None,
                heartbeat_at: None,
                claim_epoch: 0,
                resume_checkpoint: None,
                checkpoint_seq: 0,
                completed_at: None,
                output: None,
                error_message: None,
                error_retryable: None,
                created_at: DateTime::UNIX_EPOCH,
                effect_id: None,
                continuity_epoch: None,
                lease_secs: None,
                carries_credentials: false,
                claimed_runtime_kind: None,
            },
        }
    }

    /// Inherit the step's queue, timeout and params and the instance's context/run.
    pub fn for_step(instance: &TaskInstance, step: &StepDef) -> Self {
        let mut builder = Self::new(instance.id, step.id.as_str(), &step.handler)
            .params(step.params.clone())
            .context(ExecutionContextBuilder::for_instance(instance).build());
        builder.task.queue_name.clone_from(&step.queue_name);
        builder.task.timeout_ms = step.timeout.map(|timeout| {
            i64::try_from(timeout.as_millis())
                .expect("fixture step timeout must fit i64 milliseconds")
        });
        builder
    }

    pub fn id(mut self, id: uuid::Uuid) -> Self {
        self.task.id = id;
        self
    }

    pub fn params(mut self, params: Value) -> Self {
        self.task.carries_credentials = orch8_types::worker::contains_credential_reference(&params);
        self.task.params = params;
        self
    }

    pub fn context(mut self, mut context: ExecutionContext) -> Self {
        context.runtime.instance_id = Some(self.task.instance_id.to_string());
        self.task.context = serde_json::to_value(context).expect("ExecutionContext must serialize");
        self
    }

    pub fn attempt(mut self, attempt: u16) -> Self {
        self.task.attempt = attempt;
        self
    }

    pub fn created_at(mut self, at: DateTime<Utc>) -> Self {
        self.task.created_at = at;
        self
    }

    /// Explicitly create a claimed fixture for lease-fencing scenarios.
    pub fn claimed_by(mut self, worker: &str, at: DateTime<Utc>) -> Self {
        self.task.state = WorkerTaskState::Claimed;
        self.task.worker_id = Some(worker.into());
        self.task.claimed_at = Some(at);
        self.task.heartbeat_at = Some(at);
        self.task.claim_epoch = 1;
        self
    }

    #[must_use]
    pub fn build(self) -> WorkerTask {
        self.task
    }
}

/// [`step`] wrapped as a [`BlockDefinition`].
#[must_use]
pub fn step_block(id: &str, handler: &str) -> BlockDefinition {
    BlockDefinition::Step(Box::new(step(id, handler)))
}

/// Exponential retry policy with `max_attempts` and `initial_backoff`,
/// doubling, capped at 60 s.
#[must_use]
pub fn retry_policy(max_attempts: u32, initial_backoff: std::time::Duration) -> RetryPolicy {
    RetryPolicy {
        max_attempts,
        jitter: orch8_types::sequence::RetryJitter::Legacy,
        rules: Vec::new(),
        initial_backoff,
        max_backoff: std::time::Duration::from_secs(60),
        backoff_multiplier: 2.0,
        retry_if: None,
        non_retryable_codes: None,
    }
}

/// Builder for a [`SequenceDefinition`] in `Production` status.
#[must_use]
pub struct SequenceBuilder {
    seq: SequenceDefinition,
}

impl SequenceBuilder {
    /// Empty sequence for `tenant`, namespace `default`, a unique name.
    pub fn new(tenant: &str) -> Self {
        let id = SequenceId::new();
        Self {
            seq: SequenceDefinition {
                embed: None,
                sub_tenant: None,
                schema: None,
                schema_version: SEQUENCE_SCHEMA_VERSION,
                id,
                tenant_id: TenantId::unchecked(tenant),
                namespace: Namespace::new("default"),
                name: format!("seq-{}", uuid::Uuid::now_v7().simple()),
                version: 1,
                deprecated: false,
                blocks: Vec::new(),
                interceptors: None,
                input_schema: None,
                sla: None,
                on_failure: None,
                on_cancel: None,
                placement: None,
                created_at: Utc::now(),
                status: SequenceStatus::Production,
            },
        }
    }

    pub fn namespace(mut self, namespace: &str) -> Self {
        self.seq.namespace = Namespace::new(namespace);
        self
    }

    pub fn name(mut self, name: &str) -> Self {
        self.seq.name = name.into();
        self
    }

    pub fn version(mut self, version: i32) -> Self {
        self.seq.version = version;
        self
    }

    pub fn status(mut self, status: SequenceStatus) -> Self {
        self.seq.status = status;
        self
    }

    /// Append several blocks.
    pub fn blocks(mut self, blocks: impl IntoIterator<Item = BlockDefinition>) -> Self {
        self.seq.blocks.extend(blocks);
        self
    }

    /// Append a block.
    pub fn block(mut self, block: BlockDefinition) -> Self {
        self.seq.blocks.push(block);
        self
    }

    /// Append a [`step`].
    pub fn step(self, id: &str, handler: &str) -> Self {
        self.block(step_block(id, handler))
    }

    /// Append a fully customised step.
    pub fn step_def(self, step: StepDef) -> Self {
        self.block(BlockDefinition::Step(Box::new(step)))
    }

    #[must_use]
    pub fn build(self) -> SequenceDefinition {
        self.seq
    }
}

/// Builder for a [`TaskInstance`] of a sequence. Defaults: `Scheduled`, not
/// due (`next_fire_at = None`), empty context, `Normal` priority, UTC.
#[must_use]
pub struct InstanceBuilder {
    inst: TaskInstance,
}

impl InstanceBuilder {
    /// Instance of `seq`, in the sequence's tenant and namespace.
    pub fn for_sequence(seq: &SequenceDefinition) -> Self {
        Self::new(seq.tenant_id.as_str(), seq.namespace.as_str(), seq.id)
    }

    /// Instance of an arbitrary sequence id (the sequence need not exist).
    pub fn new(tenant: &str, namespace: &str, sequence_id: SequenceId) -> Self {
        let now = Utc::now();
        Self {
            inst: TaskInstance {
                claimed_at: None,
                id: InstanceId::new(),
                sub_tenant: None,
                sequence_id,
                tenant_id: TenantId::unchecked(tenant),
                namespace: Namespace::new(namespace),
                state: InstanceState::Scheduled,
                next_fire_at: None,
                priority: Priority::Normal,
                timezone: "UTC".into(),
                metadata: json!({}),
                context: ExecutionContextBuilder::new().build(),
                concurrency_key: None,
                max_concurrency: None,
                idempotency_key: None,
                session_id: None,
                parent_instance_id: None,
                budget: None,
                created_at: now,
                updated_at: now,
            },
        }
    }

    pub fn state(mut self, state: InstanceState) -> Self {
        self.inst.state = state;
        self
    }

    pub fn next_fire_at(mut self, at: Option<DateTime<Utc>>) -> Self {
        self.inst.next_fire_at = at;
        self
    }

    /// `Scheduled` and due one second ago, so the next claim picks it up.
    pub fn due_now(self) -> Self {
        self.state(InstanceState::Scheduled)
            .next_fire_at(Some(Utc::now() - Duration::seconds(1)))
    }

    /// `Scheduled` and due at `at` (e.g. a virtual clock's `now`).
    pub fn due_at(self, at: DateTime<Utc>) -> Self {
        self.state(InstanceState::Scheduled).next_fire_at(Some(at))
    }

    pub fn data(mut self, data: Value) -> Self {
        self.inst.context.data = data;
        self
    }

    /// Set `context.config` (default `null`).
    pub fn config(mut self, config: Value) -> Self {
        self.inst.context.config = config;
        self
    }

    /// Replace the whole execution context.
    pub fn context(mut self, context: ExecutionContext) -> Self {
        self.inst.context = context;
        self
    }

    pub fn metadata(mut self, metadata: Value) -> Self {
        self.inst.metadata = metadata;
        self
    }

    pub fn priority(mut self, priority: Priority) -> Self {
        self.inst.priority = priority;
        self
    }

    pub fn idempotency_key(mut self, key: &str) -> Self {
        self.inst.idempotency_key = Some(key.into());
        self
    }

    pub fn concurrency(mut self, key: &str, max: u32) -> Self {
        self.inst.concurrency_key = Some(key.into());
        self.inst.max_concurrency = Some(max);
        self
    }

    pub fn parent(mut self, parent: InstanceId) -> Self {
        self.inst.parent_instance_id = Some(parent);
        self
    }

    pub fn id(mut self, id: InstanceId) -> Self {
        self.inst.id = id;
        self
    }

    pub fn created_at(mut self, at: DateTime<Utc>) -> Self {
        self.inst.created_at = at;
        self.inst.updated_at = at;
        self
    }

    #[must_use]
    pub fn build(self) -> TaskInstance {
        self.inst
    }
}

/// The id of the first block of `seq` (handy for output lookups).
#[must_use]
pub fn first_block_id(seq: &SequenceDefinition) -> BlockId {
    match seq.blocks.first().expect("sequence has no blocks") {
        BlockDefinition::Step(s) => s.id.clone(),
        other => panic!("first block is not a step: {other:?}"),
    }
}

/// Explicitly acknowledge terminal-policy fixtures without executing callbacks.
/// Use only when a test isolates unrelated retention behavior. This does not
/// steal future leases or establish that real terminal side effects ran.
pub async fn acknowledge_terminal_policies(storage: &dyn crate::StorageBackend) {
    for _ in 0..1024 {
        let now = Utc::now();
        let claims = storage
            .claim_terminal_intents(now, now + chrono::Duration::minutes(5), 64)
            .await
            .expect("claim terminal policy fixtures");
        if claims.is_empty() {
            return;
        }
        for claim in claims {
            assert!(
                storage
                    .settle_terminal_intent(&claim, false, None)
                    .await
                    .expect("acknowledge terminal policy fixture")
            );
        }
    }
    panic!("terminal policy fixture acknowledgement exceeded its bounded batch budget");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn worker_claim_requires_explicit_opt_in_and_context_is_bound_to_instance() {
        let id = InstanceId::new();
        let context = ExecutionContextBuilder::new().run_id("run").build();
        let task = WorkerTaskBuilder::new(id, "step", "noop")
            .params(json!({"token": "credentials://test/key"}))
            .context(context)
            .build();
        assert_eq!(task.context["runtime"]["instance_id"], id.to_string());
        assert_eq!(task.context["runtime"]["run_id"], "run");
        assert!(task.carries_credentials);
        assert_eq!(task.state, WorkerTaskState::Pending);
        let at = DateTime::UNIX_EPOCH + Duration::seconds(30);
        let claimed = WorkerTaskBuilder::new(id, "step", "noop")
            .claimed_by("worker", at)
            .build();
        assert_eq!(claimed.state, WorkerTaskState::Claimed);
        assert_eq!(claimed.worker_id.as_deref(), Some("worker"));
        assert_eq!(claimed.claimed_at, Some(at));
        assert_eq!(claimed.heartbeat_at, Some(at));
        assert_eq!(claimed.claim_epoch, 1);
        assert!(claimed.completed_at.is_none() && claimed.output.is_none());
    }

    #[tokio::test]
    async fn worker_builder_round_trips_through_storage_without_claiming() {
        use crate::{InstanceStore, SequenceStore, WorkerStore};
        let storage = crate::sqlite::SqliteStorage::in_memory().await.unwrap();
        let step = StepBuilder::new("work", "external").queue("pool").build();
        let seq = SequenceBuilder::new("tenant")
            .step_def(step.clone())
            .build();
        let inst = InstanceBuilder::for_sequence(&seq).build();
        storage.create_sequence(&seq).await.unwrap();
        storage.create_instance(&inst).await.unwrap();
        let task = WorkerTaskBuilder::for_step(&inst, &step).build();
        storage.create_worker_task(&task).await.unwrap();
        let stored = storage.get_worker_task(task.id).await.unwrap().unwrap();
        assert_eq!(stored.instance_id, inst.id);
        assert_eq!(stored.block_id, step.id);
        assert_eq!(stored.context, task.context);
        assert_eq!(stored.state, WorkerTaskState::Pending);
        assert!(stored.claimed_at.is_none());
        assert!(stored.worker_id.is_none());
    }

    #[test]
    fn new_builders_preserve_scope_and_safe_deterministic_defaults() {
        let step = StepBuilder::new("work", "external")
            .params(json!({"x": 1}))
            .queue("pool")
            .timeout(std::time::Duration::from_secs(2))
            .build();
        assert!(step.cancellable);
        let seq = SequenceBuilder::new("tenant")
            .namespace("ns")
            .step_def(step.clone())
            .build();
        let inst = InstanceBuilder::for_sequence(&seq).build();
        let context = ExecutionContextBuilder::for_instance(&inst)
            .data(json!({"input": 2}))
            .config(json!({"mode": "test"}))
            .run_id("run-1")
            .build();
        let inst = InstanceBuilder::for_sequence(&seq)
            .id(inst.id)
            .context(context)
            .build();
        let task = WorkerTaskBuilder::for_step(&inst, &step).build();
        assert_eq!(task.instance_id, inst.id);
        assert_eq!(task.block_id, step.id);
        assert_eq!(task.handler_name, "external");
        assert_eq!(task.queue_name.as_deref(), Some("pool"));
        assert_eq!(task.timeout_ms, Some(2000));
        assert_eq!(task.params, json!({"x": 1}));
        assert_eq!(task.context["runtime"]["instance_id"], inst.id.to_string());
        assert_eq!(task.context["runtime"]["run_id"], "run-1");
        assert_eq!(task.context["data"], json!({"input": 2}));
        assert_eq!(task.state, WorkerTaskState::Pending);
        assert_eq!(task.claim_epoch, 0);
        assert!(
            task.worker_id.is_none() && task.claimed_at.is_none() && task.completed_at.is_none()
        );
        assert!(task.effect_id.is_none() && task.continuity_epoch.is_none());
        assert_eq!(
            task.created_at,
            WorkerTaskBuilder::for_step(&inst, &step).build().created_at
        );
        assert_eq!(
            serde_json::to_value(ExecutionContextBuilder::new().build()).unwrap(),
            serde_json::to_value(ExecutionContext::default()).unwrap()
        );
        assert!(inst.next_fire_at.is_none());
    }

    #[test]
    fn step_uses_serde_defaults_like_a_submitted_sequence() {
        let s = step("a", "noop");
        assert!(s.cancellable);
        assert_eq!(s.id.as_str(), "a");
        assert_eq!(s.handler, "noop");
        assert!(s.retry.is_none() && s.delay.is_none() && s.timeout.is_none());
    }

    #[test]
    fn sequence_builder_appends_blocks_in_order() {
        let seq = SequenceBuilder::new("t")
            .step("a", "noop")
            .step("b", "log")
            .build();
        let ids: Vec<_> = seq
            .blocks
            .iter()
            .map(|b| match b {
                BlockDefinition::Step(s) => s.id.as_str().to_owned(),
                _ => unreachable!(),
            })
            .collect();
        assert_eq!(ids, ["a", "b"]);
        assert_eq!(seq.tenant_id.as_str(), "t");
        assert_eq!(seq.status, SequenceStatus::Production);
    }

    #[test]
    fn instance_builder_inherits_sequence_scope_and_is_not_due_by_default() {
        let seq = SequenceBuilder::new("t").namespace("ns").build();
        let inst = InstanceBuilder::for_sequence(&seq).build();
        assert_eq!(inst.sequence_id, seq.id);
        assert_eq!(inst.tenant_id.as_str(), "t");
        assert_eq!(inst.namespace.as_str(), "ns");
        assert_eq!(inst.state, InstanceState::Scheduled);
        assert!(inst.next_fire_at.is_none());
    }

    #[test]
    fn due_now_is_in_the_past() {
        let seq = SequenceBuilder::new("t").build();
        let inst = InstanceBuilder::for_sequence(&seq).due_now().build();
        assert!(inst.next_fire_at.expect("due") < Utc::now());
    }
}
