//! Criterion benchmarks for engine hot paths: expression processing, template
//! resolution, externalized-marker preload.

use orch8_storage::OptionalCapabilities as _;
use std::future::Future;
use std::hint::black_box;
use std::sync::Arc;

use chrono::Utc;
use criterion::{BatchSize, Criterion, criterion_group, criterion_main};
use serde_json::json;
use tokio::runtime::Runtime;

use orch8_engine::evaluator::{EvalOutcome, TerminalReason};
use orch8_engine::handlers::StepContext;
use orch8_storage::sqlite::SqliteStorage;
use orch8_storage::{ExecutionTreeStore, InstanceStore, SequenceStore, StorageBackend};
use orch8_types::context::ExecutionContext;
use orch8_types::execution::{BlockType, ExecutionNode, NodeState};
use orch8_types::ids::{BlockId, ExecutionNodeId, InstanceId, Namespace, SequenceId, TenantId};
use orch8_types::instance::{InstanceState, Priority, TaskInstance};
use orch8_types::sequence::{BlockDefinition, SequenceDefinition, SequenceStatus, StepDef};

// Criterion runs an async benchmark's batch setup inside the Tokio runtime.
// Blocking that runtime directly panics; move setup onto its blocking thread.
fn block_on_in_place<F: Future>(future: F) -> F::Output {
    tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(future))
}

fn completed_evaluation(outcome: EvalOutcome) -> EvalOutcome {
    assert!(
        matches!(
            outcome,
            EvalOutcome::Done {
                reason: TerminalReason::Succeeded
            }
        ),
        "benchmark must execute its workflow successfully: {outcome:?}"
    );
    outcome
}

fn make_sequence() -> SequenceDefinition {
    SequenceDefinition {
        embed: None,
        sub_tenant: None,
        schema: None,
        schema_version: orch8_types::sequence::SEQUENCE_SCHEMA_VERSION,
        id: SequenceId::new(),
        tenant_id: TenantId::unchecked("bench"),
        namespace: Namespace::new("default"),
        name: "bench_seq".into(),
        version: 1,
        deprecated: false,
        status: SequenceStatus::default(),
        blocks: vec![BlockDefinition::Step(Box::new(StepDef {
            id: BlockId::new("s1"),
            handler: "noop".into(),
            params: json!({}),
            delay: None,
            retry: None,
            timeout: None,
            rate_limit_key: None,
            rate_budget: None,
            placement: None,
            send_window: None,
            context_access: None,
            cancellable: true,
            wait_for_input: None,
            queue_name: None,
            deadline: None,
            on_deadline_breach: None,
            fallback_handler: None,
            cache_key: None,
            output_schema: None,
            when: None,
            compensation: None,
        }))],
        interceptors: None,
        input_schema: None,
        sla: None,
        on_failure: None,
        on_cancel: None,
        placement: None,
        created_at: Utc::now(),
    }
}

fn make_flat_sequence(count: usize) -> SequenceDefinition {
    let mut sequence = make_sequence();
    let BlockDefinition::Step(template) = sequence.blocks.pop().unwrap() else {
        unreachable!("base benchmark sequence contains one step")
    };
    sequence.blocks = (0..count)
        .map(|index| {
            let mut step = template.clone();
            step.id = BlockId::new(format!("s1_{index}"));
            BlockDefinition::Step(step)
        })
        .collect();
    sequence
}

fn noop_handlers() -> orch8_engine::handlers::HandlerRegistry {
    let mut handlers = orch8_engine::handlers::HandlerRegistry::new();
    handlers.register("noop", |_ctx| async { Ok(json!({})) });
    handlers
}

fn make_instance(seq_id: SequenceId) -> TaskInstance {
    let now = Utc::now();
    TaskInstance {
        claimed_at: None,
        sub_tenant: None,
        id: InstanceId::new(),
        sequence_id: seq_id,
        tenant_id: TenantId::unchecked("bench"),
        namespace: Namespace::new("default"),
        state: InstanceState::Scheduled,
        next_fire_at: Some(now - chrono::Duration::seconds(10)),
        priority: Priority::Normal,
        timezone: "UTC".into(),
        metadata: json!({}),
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

fn make_context() -> ExecutionContext {
    ExecutionContext {
        data: json!({
            "user": {
                "name": "Alice",
                "age": 30,
                "email": "alice@example.com",
                "scores": [85, 92, 78, 95, 88]
            },
            "order": {
                "id": "ORD-12345",
                "total": 149.99,
                "items": 3,
                "status": "confirmed"
            },
            "flags": {
                "premium": true,
                "beta": false,
                "region": "us-east"
            }
        }),
        config: json!({
            "max_retries": 5,
            "timeout_ms": 30000,
            "feature_flags": {"new_ui": true}
        }),
        audit: vec![],
        runtime: orch8_types::context::RuntimeContext::default(),
    }
}

fn make_outputs() -> serde_json::Value {
    json!({
        "fetch_user": {"status": 200, "body": {"id": 42, "verified": true}},
        "validate_order": {"valid": true, "amount": 149.99},
        "send_email": {"delivered": true, "message_id": "msg-abc123"}
    })
}

// Note: orch8_engine::expression::evaluate is a safe expression evaluator
// (not arbitrary code execution). It parses a simple DSL for path references,
// comparisons, and arithmetic against a typed context.

fn bench_expression_processing(c: &mut Criterion) {
    let ctx = make_context();
    let outputs = make_outputs();

    c.bench_function("expr_simple_path", |b| {
        b.iter(|| {
            orch8_engine::expression::evaluate(black_box("context.data.user.name"), &ctx, &outputs)
        });
    });

    c.bench_function("expr_comparison", |b| {
        b.iter(|| {
            orch8_engine::expression::evaluate(
                black_box("context.data.order.total > 100"),
                &ctx,
                &outputs,
            )
        });
    });

    c.bench_function("expr_logical_compound", |b| {
        b.iter(|| {
            orch8_engine::expression::evaluate(
                black_box("context.data.flags.premium == true && context.data.order.items > 2"),
                &ctx,
                &outputs,
            )
        });
    });

    c.bench_function("expr_arithmetic", |b| {
        b.iter(|| {
            orch8_engine::expression::evaluate(
                black_box("context.data.user.age * 2 + 10"),
                &ctx,
                &outputs,
            )
        });
    });

    c.bench_function("expr_output_reference", |b| {
        b.iter(|| {
            orch8_engine::expression::evaluate(
                black_box("outputs.fetch_user.status == 200"),
                &ctx,
                &outputs,
            )
        });
    });

    c.bench_function("expr_complex_nested", |b| {
        b.iter(|| {
            orch8_engine::expression::evaluate(
                black_box("(context.data.order.total > 100 && outputs.validate_order.valid == true) || context.data.flags.beta == true"),
                &ctx,
                &outputs,
            )
        });
    });

    c.bench_function("expr_runtime_field", |b| {
        b.iter(|| orch8_engine::expression::evaluate(black_box("runtime.attempt"), &ctx, &outputs));
    });

    // Path resolving to a LARGE object/array — measures the terminal `clone()`
    // in `navigate_json`. `big.items` is a 200-element array of objects.
    let big_outputs = json!({
        "big": {
            "items": (0..200).map(|i| json!({"id": i, "name": format!("item-{i}"), "tags": ["a","b","c"]})).collect::<Vec<_>>()
        }
    });
    c.bench_function("expr_len_of_large_array", |b| {
        b.iter(|| {
            orch8_engine::expression::evaluate(
                black_box("len(outputs.big.items) > 0"),
                &ctx,
                &big_outputs,
            )
        });
    });

    c.bench_function("expr_is_truthy", |b| {
        let val = json!(42);
        b.iter(|| orch8_engine::expression::is_truthy(black_box(&val)));
    });
}

fn bench_template_resolution(c: &mut Criterion) {
    let ctx = make_context();
    let outputs = make_outputs();

    c.bench_function("template_simple", |b| {
        let template = json!("{{context.data.user.name}}");
        b.iter(|| orch8_engine::template::resolve(black_box(&template), &ctx, &outputs).unwrap());
    });

    c.bench_function("template_inline_mixed", |b| {
        let template =
            json!("Hello {{context.data.user.name}}, order {{context.data.order.id}} confirmed");
        b.iter(|| orch8_engine::template::resolve(black_box(&template), &ctx, &outputs).unwrap());
    });

    c.bench_function("template_nested_object", |b| {
        let template = json!({
            "to": "{{context.data.user.email}}",
            "subject": "Order {{context.data.order.id}}",
            "body": {
                "name": "{{context.data.user.name}}",
                "total": "{{context.data.order.total}}",
                "message_id": "{{outputs.send_email.message_id}}"
            }
        });
        b.iter(|| orch8_engine::template::resolve(black_box(&template), &ctx, &outputs).unwrap());
    });

    c.bench_function("template_no_placeholders", |b| {
        let template = json!({"static": "value", "count": 42, "active": true});
        b.iter(|| orch8_engine::template::resolve(black_box(&template), &ctx, &outputs).unwrap());
    });

    c.bench_function("template_with_fallback", |b| {
        let template = json!("{{context.data.missing_key|default_value}}");
        b.iter(|| orch8_engine::template::resolve(black_box(&template), &ctx, &outputs).unwrap());
    });
}

fn bench_expression_throughput(c: &mut Criterion) {
    let ctx = make_context();
    let outputs = make_outputs();

    let expressions = vec![
        "context.data.user.name",
        "context.data.order.total > 100",
        "context.data.flags.premium == true && context.data.order.items > 2",
        "outputs.fetch_user.status == 200",
        "context.data.user.age * 2 + 10",
    ];

    c.bench_function("expr_throughput_1000_mixed", |b| {
        b.iter(|| {
            for _ in 0..200 {
                for expr in &expressions {
                    orch8_engine::expression::evaluate(black_box(expr), &ctx, &outputs);
                }
            }
        });
    });
}

// ---- Preload benchmarks -----------------------------------------------------

fn mk_instance(data: serde_json::Value) -> TaskInstance {
    let now = Utc::now();
    TaskInstance {
        claimed_at: None,
        sub_tenant: None,
        id: InstanceId::new(),
        sequence_id: SequenceId::new(),
        tenant_id: TenantId::unchecked("bench"),
        namespace: Namespace::new("ns"),
        state: InstanceState::Running,
        next_fire_at: None,
        priority: Priority::Normal,
        timezone: "UTC".into(),
        metadata: json!({}),
        context: ExecutionContext {
            data,
            config: json!({}),
            audit: vec![],
            runtime: orch8_types::context::RuntimeContext::default(),
        },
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

fn marker(ref_key: &str) -> serde_json::Value {
    json!({ "_externalized": true, "_ref": ref_key })
}

/// Seed `n_instances`, each with `refs_per_instance` top-level externalized
/// markers. Payloads are a fixed ~1 KiB blob — small enough that the work is
/// dominated by fetch/marker-walk overhead rather than JSON clone cost.
async fn seed_preload_batch(
    n_instances: usize,
    refs_per_instance: usize,
) -> (orch8_storage::sqlite::SqliteStorage, Vec<TaskInstance>) {
    let storage = orch8_storage::sqlite::SqliteStorage::in_memory()
        .await
        .unwrap();
    let payload = json!({ "blob": "x".repeat(1024) });

    let mut instances = Vec::with_capacity(n_instances);
    for i in 0..n_instances {
        // Build the instance shell FIRST so its row can land in task_instances
        // before any externalized_state rows reference it — the FK (see
        // `orch8-storage/src/sqlite/schema.rs::externalized_state.instance_id`)
        // is enforced under `PRAGMA foreign_keys = ON` and would otherwise
        // reject the insert with a constraint violation.
        let mut obj = serde_json::Map::with_capacity(refs_per_instance + 1);
        obj.insert("keep_small".into(), json!("scalar"));
        let mut inst = mk_instance(serde_json::Value::Object(obj));
        let inst_id = inst.id;
        storage.create_instance(&inst).await.unwrap();

        let mut data_obj = match inst.context.data {
            serde_json::Value::Object(m) => m,
            _ => serde_json::Map::new(),
        };
        for j in 0..refs_per_instance {
            let ref_k = format!("{}:ctx:data:f{}_{}", inst_id.into_uuid(), i, j);
            async {
                storage
                    .resources()?
                    .save_externalized_state(inst_id, &ref_k, &payload)
                    .await
            }
            .await
            .unwrap();
            data_obj.insert(format!("f{j}"), marker(&ref_k));
        }
        inst.context.data = serde_json::Value::Object(data_obj);
        instances.push(inst);
    }
    (storage, instances)
}

fn bench_preload(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();

    // 1) No markers: early-return path — measures the scan overhead only.
    c.bench_function("preload_no_markers_50_instances", |b| {
        let (storage, template) = rt.block_on(async { seed_preload_batch(50, 0).await });
        b.to_async(&rt).iter(|| async {
            let mut batch = template.clone();
            orch8_engine::preload::preload_externalized_markers(
                black_box(&storage),
                black_box(&mut batch),
            )
            .await;
        });
    });

    // 2) Typical: 50 instances × 2 refs each = 100 markers in one batch.
    c.bench_function("preload_50x2_markers", |b| {
        let (storage, template) = rt.block_on(async { seed_preload_batch(50, 2).await });
        b.to_async(&rt).iter(|| async {
            let mut batch = template.clone();
            orch8_engine::preload::preload_externalized_markers(
                black_box(&storage),
                black_box(&mut batch),
            )
            .await;
        });
    });

    // 3) Wide: 100 instances × 4 refs each = 400 markers. Exercises dedup
    //    and the hydration walk at realistic fan-out.
    c.bench_function("preload_100x4_markers", |b| {
        let (storage, template) = rt.block_on(async { seed_preload_batch(100, 4).await });
        b.to_async(&rt).iter(|| async {
            let mut batch = template.clone();
            orch8_engine::preload::preload_externalized_markers(
                black_box(&storage),
                black_box(&mut batch),
            )
            .await;
        });
    });
}

// ---- flatten_blocks benchmark ----------------------------------------------

fn make_nested_blocks(depth: usize, breadth: usize) -> Vec<orch8_types::sequence::BlockDefinition> {
    use orch8_types::ids::BlockId;
    use orch8_types::sequence::{BlockDefinition, StepDef};

    fn build_level(level: usize, breadth: usize, path: &str) -> Vec<BlockDefinition> {
        if level == 0 {
            return (0..breadth)
                .map(|i| {
                    BlockDefinition::Step(Box::new(StepDef {
                        id: BlockId::new(format!("s_{path}{i}")),
                        handler: "noop".into(),
                        params: serde_json::json!({}),
                        delay: None,
                        retry: None,
                        timeout: None,
                        rate_limit_key: None,
                        rate_budget: None,
                        placement: None,
                        send_window: None,
                        context_access: None,
                        cancellable: true,
                        wait_for_input: None,
                        queue_name: None,
                        deadline: None,
                        on_deadline_breach: None,
                        fallback_handler: None,
                        cache_key: None,
                        output_schema: None,
                        when: None,
                        compensation: None,
                    }))
                })
                .collect();
        }
        vec![BlockDefinition::Parallel(Box::new(
            orch8_types::sequence::ParallelDef {
                id: BlockId::new(format!("p_{path}")),
                branches: (0..breadth)
                    .map(|branch| build_level(level - 1, breadth, &format!("{path}{branch}_")))
                    .collect(),
            },
        ))]
    }

    build_level(depth, breadth, "")
}

fn bench_flatten_blocks(c: &mut Criterion) {
    for (name, depth, breadth, count) in [
        ("flatten_blocks_50_flat", 0, 50, 50),
        ("flatten_blocks_31_nested", 2, 3, 31),
        ("flatten_blocks_23_deep", 3, 2, 23),
    ] {
        let blocks = make_nested_blocks(depth, breadth);
        let flattened = orch8_engine::evaluator::flatten_blocks(&blocks);
        assert_eq!(flattened.len(), count, "benchmark name must match its size");
        assert_eq!(
            flattened
                .iter()
                .map(|(id, _)| *id)
                .collect::<std::collections::BTreeSet<_>>()
                .len(),
            count,
            "benchmark block IDs must be unique"
        );
        c.bench_function(name, |b| {
            b.iter(|| orch8_engine::evaluator::flatten_blocks(black_box(&blocks)));
        });
    }
}

// ---- evaluate() tree benchmark ---------------------------------------------

#[allow(clippy::too_many_lines)]
fn bench_evaluate_deep_tree(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();

    c.bench_function("evaluate_flat_10_steps", |b| {
        b.to_async(&rt).iter_batched(
            || {
                let s = block_on_in_place(SqliteStorage::in_memory()).unwrap();
                let seq = make_flat_sequence(10);
                assert_eq!(
                    seq.blocks.len(),
                    10,
                    "flat benchmark must contain ten steps"
                );
                block_on_in_place(s.create_sequence(&seq)).unwrap();
                let mut inst = make_instance(seq.id);
                inst.state = InstanceState::Running;
                block_on_in_place(s.create_instance(&inst)).unwrap();

                let mut nodes = Vec::new();
                for block in &seq.blocks {
                    let BlockDefinition::Step(step) = block else {
                        unreachable!("flat benchmark contains only steps")
                    };
                    nodes.push(ExecutionNode {
                        id: ExecutionNodeId::new(),
                        instance_id: inst.id,
                        block_id: step.id.clone(),
                        parent_id: None,
                        block_type: BlockType::Step,
                        branch_index: None,
                        state: NodeState::Pending,
                        started_at: None,
                        completed_at: None,
                    });
                }
                block_on_in_place(s.create_execution_nodes_batch(&nodes)).unwrap();
                let storage: Arc<dyn StorageBackend> = Arc::new(s);
                (storage, noop_handlers(), inst, seq)
            },
            |(storage, handlers, inst, seq)| async move {
                completed_evaluation(
                    orch8_engine::evaluator::evaluate(&storage, &handlers, &inst, &seq)
                        .await
                        .unwrap(),
                );
            },
            BatchSize::SmallInput,
        );
    });

    c.bench_function("evaluate_parallel_4_branches", |b| {
        b.to_async(&rt).iter_batched(
            || {
                let s = block_on_in_place(SqliteStorage::in_memory()).unwrap();
                let seq = SequenceDefinition {
                    embed: None,
                    sub_tenant: None,
                    schema: None,
                    schema_version: orch8_types::sequence::SEQUENCE_SCHEMA_VERSION,
                    id: SequenceId::new(),
                    tenant_id: TenantId::unchecked("bench"),
                    namespace: Namespace::new("default"),
                    name: "parallel_seq".into(),
                    version: 1,
                    deprecated: false,
                    status: SequenceStatus::default(),
                    blocks: vec![BlockDefinition::Parallel(Box::new(
                        orch8_types::sequence::ParallelDef {
                            id: BlockId::new("par1"),
                            branches: (0..4)
                                .map(|i| {
                                    vec![BlockDefinition::Step(Box::new(StepDef {
                                        id: BlockId::new(format!("par_step_{i}")),
                                        handler: "noop".into(),
                                        params: serde_json::json!({}),
                                        delay: None,
                                        retry: None,
                                        timeout: None,
                                        rate_limit_key: None,
                                        rate_budget: None,
                                        placement: None,
                                        send_window: None,
                                        context_access: None,
                                        cancellable: true,
                                        wait_for_input: None,
                                        queue_name: None,
                                        deadline: None,
                                        on_deadline_breach: None,
                                        fallback_handler: None,
                                        cache_key: None,
                                        output_schema: None,
                                        when: None,
                                        compensation: None,
                                    }))]
                                })
                                .collect(),
                        },
                    ))],
                    interceptors: None,
                    input_schema: None,
                    sla: None,
                    on_failure: None,
                    on_cancel: None,
                    placement: None,
                    created_at: Utc::now(),
                };
                block_on_in_place(s.create_sequence(&seq)).unwrap();
                let mut inst = make_instance(seq.id);
                inst.state = InstanceState::Running;
                block_on_in_place(s.create_instance(&inst)).unwrap();
                let storage: Arc<dyn StorageBackend> = Arc::new(s);
                (storage, noop_handlers(), inst, seq)
            },
            |(storage, handlers, inst, seq)| async move {
                completed_evaluation(
                    orch8_engine::evaluator::evaluate(&storage, &handlers, &inst, &seq)
                        .await
                        .unwrap(),
                );
            },
            BatchSize::SmallInput,
        );
    });
}

/// Regression benchmark for in-process `Parallel` latency.
///
/// Each branch performs 25 ms of asynchronous work. A serial evaluator takes
/// roughly 50 ms; a dispatcher that runs both independent leaves together
/// should complete in roughly 25 ms. The storage/setup work is outside the
/// timed section so the result isolates evaluator dispatch latency.
fn bench_parallel_in_process_latency(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();

    c.bench_function("parallel_in_process_two_25ms_branches", |b| {
        b.to_async(&rt).iter_batched(
            || {
                tokio::task::block_in_place(|| {
                    tokio::runtime::Handle::current().block_on(async {
                        let storage = SqliteStorage::in_memory().await.unwrap();
                        let sequence = SequenceDefinition {
                            embed: None,
                            sub_tenant: None,
                            schema: None,
                            schema_version: orch8_types::sequence::SEQUENCE_SCHEMA_VERSION,
                            id: SequenceId::new(),
                            tenant_id: TenantId::unchecked("bench"),
                            namespace: Namespace::new("default"),
                            name: "parallel_latency".into(),
                            version: 1,
                            deprecated: false,
                            status: SequenceStatus::default(),
                            blocks: vec![BlockDefinition::Parallel(Box::new(
                                orch8_types::sequence::ParallelDef {
                                    id: BlockId::new("parallel"),
                                    branches: ["left", "right"]
                                        .into_iter()
                                        .map(|id| {
                                            vec![BlockDefinition::Step(Box::new(StepDef {
                                                id: BlockId::new(id),
                                                handler: "bench_sleep".into(),
                                                params: json!({}),
                                                delay: None,
                                                retry: None,
                                                timeout: None,
                                                rate_limit_key: None,
                                                rate_budget: None,
                                                placement: None,
                                                send_window: None,
                                                context_access: None,
                                                cancellable: true,
                                                wait_for_input: None,
                                                queue_name: None,
                                                deadline: None,
                                                on_deadline_breach: None,
                                                fallback_handler: None,
                                                cache_key: None,
                                                output_schema: None,
                                                when: None,
                                                compensation: None,
                                            }))]
                                        })
                                        .collect(),
                                },
                            ))],
                            interceptors: None,
                            input_schema: None,
                            sla: None,
                            on_failure: None,
                            on_cancel: None,
                            placement: None,
                            created_at: Utc::now(),
                        };
                        storage.create_sequence(&sequence).await.unwrap();
                        let mut instance = make_instance(sequence.id);
                        instance.state = InstanceState::Running;
                        storage.create_instance(&instance).await.unwrap();

                        let mut handlers = orch8_engine::handlers::HandlerRegistry::new();
                        handlers.register("bench_sleep", |_ctx| async {
                            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                            Ok(json!({"slept": true}))
                        });
                        (storage, instance, sequence, handlers)
                    })
                })
            },
            |(storage, instance, sequence, handlers)| async move {
                let storage: Arc<dyn StorageBackend> = Arc::new(storage);
                completed_evaluation(
                    orch8_engine::evaluator::evaluate(
                        black_box(&storage),
                        black_box(&handlers),
                        black_box(&instance),
                        black_box(&sequence),
                    )
                    .await
                    .unwrap(),
                )
            },
            BatchSize::SmallInput,
        );
    });
}

fn bench_tick_once(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();

    for count in [1, 10, 50, 100] {
        c.bench_function(&format!("tick_once_{count}_instances"), |b| {
            b.to_async(&rt).iter_batched(
                || {
                    let s = block_on_in_place(SqliteStorage::in_memory()).unwrap();
                    let seq = make_sequence();
                    block_on_in_place(s.create_sequence(&seq)).unwrap();
                    let batch: Vec<TaskInstance> = (0..count)
                        .map(|_| {
                            let mut inst = make_instance(seq.id);
                            inst.state = InstanceState::Scheduled;
                            inst.next_fire_at = Some(Utc::now() - chrono::Duration::seconds(10));
                            inst
                        })
                        .collect();
                    block_on_in_place(s.create_instances_batch(&batch)).unwrap();

                    let config = orch8_types::config::SchedulerConfig {
                        tick_interval_ms: 1000,
                        batch_size: 200,
                        max_concurrent_steps: 100,
                        max_instances_per_tenant: 0,
                        stale_instance_threshold_secs: 300,
                        node_reaper_tick_secs: 60,
                        node_reaper_stale_secs: 300,
                        worker_reaper_tick_secs: 60,
                        worker_reaper_stale_secs: 300,
                        cron_tick_secs: 60,
                        shutdown_grace_period_secs: 10,
                        max_context_bytes: 0,
                        externalization_mode: orch8_types::config::ExternalizationMode::Never,
                        externalize_output_threshold: 0,
                        ..orch8_types::config::SchedulerConfig::default()
                    };
                    let handlers = noop_handlers();
                    let cache = orch8_engine::sequence_cache::SequenceCache::new(
                        64,
                        std::time::Duration::from_secs(60),
                    );
                    let cancel = tokio_util::sync::CancellationToken::new();
                    (s, config, handlers, cache, cancel)
                },
                |(s, config, handlers, cache, cancel)| async move {
                    let storage: Arc<dyn StorageBackend> = Arc::new(s);
                    let handlers = Arc::new(handlers);
                    let semaphore = Arc::new(tokio::sync::Semaphore::new(
                        config.max_concurrent_steps as usize,
                    ));
                    let cache = Arc::new(cache);
                    let result = orch8_engine::scheduler::tick_once(
                        &storage, &handlers, &semaphore, &config, &cache, &cancel,
                    )
                    .await
                    .unwrap();
                    assert_eq!(result.instances_advanced, count);
                    assert_eq!(result.steps_executed, count);
                    // A bounded tick can leave durable terminal work for the
                    // next tick. A wake timestamp distinguishes that work
                    // from an unexpected instance left in Scheduled.
                    assert!(!result.has_pending_work || result.next_wake_at.is_some());
                },
                BatchSize::SmallInput,
            );
        });
    }

    c.bench_function("tick_once_empty", |b| {
        let storage: Arc<dyn StorageBackend> =
            Arc::new(rt.block_on(SqliteStorage::in_memory()).unwrap());
        let config = orch8_types::config::SchedulerConfig::default();
        let handlers = Arc::new(orch8_engine::handlers::HandlerRegistry::new());
        let semaphore = Arc::new(tokio::sync::Semaphore::new(
            config.max_concurrent_steps as usize,
        ));
        let cache = Arc::new(orch8_engine::sequence_cache::SequenceCache::new(
            64,
            std::time::Duration::from_secs(60),
        ));
        let cancel = tokio_util::sync::CancellationToken::new();

        b.iter(|| {
            rt.block_on(orch8_engine::scheduler::tick_once(
                &storage, &handlers, &semaphore, &config, &cache, &cancel,
            ))
            .unwrap();
        });
    });
}

/// Build a JSON blob of roughly `target_bytes` by repeating key/value pairs —
/// approximates real `ExecutionContext.data` shapes (flat map of step outputs).
fn make_context_data(target_bytes: usize) -> serde_json::Value {
    let mut map = serde_json::Map::new();
    let mut size = 0usize;
    let mut i = 0u32;
    while size < target_bytes {
        let key = format!("step_output_{i}");
        let value = json!({
            "status": "completed",
            "output": format!("result payload for step {i} with some representative body text"),
            "duration_ms": i * 7,
        });
        size += key.len() + value.to_string().len();
        map.insert(key, value);
        i += 1;
    }
    serde_json::Value::Object(map)
}

fn bench_step_context_clone(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let storage: Arc<dyn StorageBackend> =
        rt.block_on(async { Arc::new(SqliteStorage::in_memory().await.unwrap()) });

    // 0 (empty), 10KB, 50KB, 256KB (DEFAULT_MAX_CONTEXT_BYTES ceiling) —
    // spans from a fresh instance up to the largest context the engine allows.
    for target_bytes in [0usize, 10 * 1024, 50 * 1024, 256 * 1024] {
        let data = make_context_data(target_bytes);
        let actual_bytes = data.to_string().len();
        let ctx = StepContext {
            effect_admission: None,
            claim_token: None,
            instance_id: InstanceId::new(),
            tenant_id: TenantId::unchecked("bench"),
            block_id: BlockId::new("b1"),
            params: json!({"foo": "bar"}),
            context: Arc::new(ExecutionContext {
                data,
                ..ExecutionContext::default()
            }),
            attempt: 0,
            storage: Arc::clone(&storage),
            wait_for_input: None,
        };
        c.bench_function(&format!("step_context_clone_{actual_bytes}b"), |b| {
            b.iter(|| black_box(ctx.clone()));
        });
    }
}

criterion_group!(
    benches,
    bench_expression_processing,
    bench_template_resolution,
    bench_expression_throughput,
    bench_preload,
    bench_flatten_blocks,
    bench_evaluate_deep_tree,
    bench_parallel_in_process_latency,
    bench_tick_once,
    bench_step_context_clone,
);
criterion_main!(benches);
