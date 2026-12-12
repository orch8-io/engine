//! Query reuse is admitted only for an unchanged captured claim snapshot.
use super::*;
use orch8_storage::testing::{
    faulty::FaultStorage,
    fixtures::{InstanceBuilder, SequenceBuilder},
};

#[tokio::test]
async fn evaluator_preloaded_blocks_skip_second_injection_query() {
    let inner: Arc<dyn StorageBackend> = Arc::new(
        orch8_storage::sqlite::SqliteStorage::in_memory()
            .await
            .unwrap(),
    );
    let sequence = SequenceBuilder::new("tenant").build();
    inner.create_sequence(&sequence).await.unwrap();
    let mut instance = InstanceBuilder::for_sequence(&sequence)
        .state(InstanceState::Running)
        .build();
    instance.context.runtime.run_id = Some("stable-run".into());
    instance.context.runtime.started_at = Some(instance.updated_at);
    inner.create_instance(&instance).await.unwrap();
    let (storage, counts) = FaultStorage::wrap(inner);
    let handlers = HandlerRegistry::new();
    let clock = orch8_types::clock::SharedClock::default();
    let stop = std::sync::atomic::AtomicBool::new(false);
    let blocks = merged_blocks(storage.as_ref(), instance.id, &sequence)
        .await
        .unwrap();
    evaluate_preloaded_with_claim_token(
        &storage,
        &handlers,
        &instance,
        &sequence,
        &clock,
        instance.updated_at,
        &stop,
        Some(&blocks),
    )
    .await
    .unwrap();
    assert_eq!(
        counts.calls("get_injected_blocks"),
        1,
        "scheduler preload must not be fetched again"
    );
    assert!(
        counts.calls("get_instance") >= 1,
        "fresh context/state check remains mandatory"
    );
}

#[test]
fn evaluator_reuses_hydrated_data_only_for_same_snapshot_and_claim() {
    let sequence = SequenceBuilder::new("tenant").build();
    let mut captured = InstanceBuilder::for_sequence(&sequence)
        .state(InstanceState::Running)
        .build();
    captured.claimed_at = Some(captured.updated_at);
    captured.context.data = serde_json::json!({"payload": "hydrated"});
    let mut durable = captured.clone();
    durable.context.data = serde_json::json!({"payload": {"_externalized": true, "_ref": "owned"}});
    let token = captured.updated_at;
    reuse_hydrated_context(&captured, &mut durable, token);
    assert_eq!(durable.context.data, captured.context.data);
    for change in ["version", "claim", "tenant", "state"] {
        let mut current = captured.clone();
        current.context.data = serde_json::json!({"fresh": true});
        match change {
            "version" => current.updated_at += chrono::Duration::microseconds(1),
            "claim" => current.claimed_at = Some(token + chrono::Duration::microseconds(1)),
            "tenant" => current.tenant_id = orch8_types::ids::TenantId::unchecked("other"),
            "state" => current.state = InstanceState::Cancelled,
            _ => unreachable!(),
        }
        reuse_hydrated_context(&captured, &mut current, token);
        assert_eq!(
            current.context.data,
            serde_json::json!({"fresh": true}),
            "{change} must invalidate preload"
        );
    }
}

#[tokio::test]
async fn evaluator_context_preload_avoids_payload_read_but_changed_version_reloads() {
    use orch8_storage::testing::fixtures::StepBuilder;
    let inner: Arc<dyn StorageBackend> = Arc::new(
        orch8_storage::sqlite::SqliteStorage::in_memory()
            .await
            .unwrap(),
    );
    let sequence = SequenceBuilder::new("tenant").build();
    inner.create_sequence(&sequence).await.unwrap();
    let mut captured = InstanceBuilder::for_sequence(&sequence)
        .state(InstanceState::Running)
        .build();
    captured.claimed_at = Some(captured.updated_at);
    captured.context.data = serde_json::json!({"payload": "hydrated"});
    let mut durable = captured.clone();
    let ref_key = format!("{}:ctx:data:payload", captured.id);
    durable.context.data = serde_json::json!({"payload": {"_externalized": true, "_ref": ref_key}});
    inner.create_instance(&durable).await.unwrap();
    async {
        inner
            .resources()?
            .save_externalized_state(captured.id, &ref_key, &serde_json::json!("hydrated"))
            .await
    }
    .await
    .unwrap();
    let (storage, counts) = FaultStorage::wrap(inner);
    let step = StepBuilder::new("read", "noop").build();
    let mut reused = durable.clone();
    reuse_hydrated_context(&captured, &mut reused, captured.updated_at);
    let resolved = crate::handlers::step_block::context_for_step(storage.as_ref(), &reused, &step)
        .await
        .unwrap();
    assert_eq!(resolved.data, captured.context.data);
    assert_eq!(counts.calls("get_externalized_state"), 0);
    durable.updated_at += chrono::Duration::microseconds(1);
    reuse_hydrated_context(&captured, &mut durable, captured.updated_at);
    let resolved = crate::handlers::step_block::context_for_step(storage.as_ref(), &durable, &step)
        .await
        .unwrap();
    assert_eq!(resolved.data, captured.context.data);
    assert_eq!(counts.calls("get_externalized_state"), 1);
}

type CallHistogram = std::collections::BTreeMap<&'static str, u64>;

fn call_histogram(counts: &orch8_storage::testing::faulty::FaultHandle) -> CallHistogram {
    let mut histogram = CallHistogram::new();
    for method in counts.call_log() {
        *histogram.entry(method).or_default() += 1;
    }
    for (method, count) in &histogram {
        assert_eq!(
            *count,
            counts.calls(method),
            "counter/log mismatch: {method}"
        );
    }
    histogram
}

fn report_calls(label: &str, histogram: &CallHistogram) {
    // --nocapture provides the complete, reproducible measurement, including
    // feature/ownership overhead. Do not mistake these API calls for SQL counts:
    // FaultStorage delegates each method to an uninstrumented SQL backend.
    eprintln!(
        "I-H12/I-H13 {label}: total_api_calls={} methods={histogram:?}",
        histogram.values().sum::<u64>()
    );
}

fn query_workflow(composite: bool, effectful: bool) -> SequenceDefinition {
    use orch8_storage::testing::fixtures::step_block;
    let handler = if effectful { "counted_native" } else { "noop" };
    let steps = vec![step_block("first", handler), step_block("second", handler)];
    let blocks = if composite {
        vec![BlockDefinition::Parallel(Box::new(
            orch8_types::sequence::ParallelDef {
                id: BlockId::new("parallel"),
                branches: steps.into_iter().map(|step| vec![step]).collect(),
            },
        ))]
    } else {
        steps
    };
    SequenceBuilder::new("query-measurement")
        .blocks(blocks)
        .build()
}

fn counting_handlers() -> HandlerRegistry {
    let mut handlers = HandlerRegistry::new();
    handlers.register("noop", |_| async { Ok(serde_json::json!({"ok": true})) });
    // Unknown native names intentionally retain durable effect admission.
    handlers.register("counted_native", |_| async {
        Ok(serde_json::json!({"ok": true}))
    });
    handlers
}

/// Model the pre-change scheduler/evaluator boundary with the current fenced
/// evaluator: the scheduler reads merged blocks, then the old evaluator entry
/// reads them again. Every other claim/evaluation operation runs for real.
async fn measure_claim_and_evaluation(
    composite: bool,
    effectful: bool,
    preloaded: bool,
) -> CallHistogram {
    let inner: Arc<dyn StorageBackend> = Arc::new(
        orch8_storage::sqlite::SqliteStorage::in_memory()
            .await
            .unwrap(),
    );
    let sequence = query_workflow(composite, effectful);
    inner.create_sequence(&sequence).await.unwrap();
    let instance = InstanceBuilder::for_sequence(&sequence).due_now().build();
    inner.create_instance(&instance).await.unwrap();
    let (storage, counts) = FaultStorage::wrap(Arc::clone(&inner));
    let clock = orch8_types::clock::SharedClock::default();
    // Placement uses process-wide tenant and sequence caches. Warm both sides
    // through the same public resolver before starting either measurement,
    // otherwise the first fixture pays a cold tenant-policy read and the next
    // inherits it, falsely attributing an extra saving to block preloading.
    let warmup_step = orch8_storage::testing::fixtures::step("warmup", "counted_native");
    let mut params = serde_json::json!({});
    assert!(
        crate::step_placement::apply_step_placement(
            storage.as_ref(),
            &instance,
            &warmup_step,
            &mut params,
            clock.now(),
        )
        .await
        .unwrap()
        .unwrap()
        .is_none()
    );
    counts.reset_counts();
    let claimed = storage
        .claim_due_instances(clock.now(), 1, 0)
        .await
        .unwrap();
    assert_eq!(claimed.len(), 1);
    let captured = &claimed[0];
    let token = captured.claimed_at.expect("durable claim token");
    let sequence = storage
        .get_sequence(captured.sequence_id)
        .await
        .unwrap()
        .unwrap();
    let blocks = merged_blocks(storage.as_ref(), captured.id, &sequence)
        .await
        .unwrap();
    let stop = std::sync::atomic::AtomicBool::new(false);
    let outcome = evaluate_preloaded_with_claim_token(
        &storage,
        &counting_handlers(),
        captured,
        &sequence,
        &clock,
        token,
        &stop,
        preloaded.then_some(blocks.as_ref()),
    )
    .await
    .unwrap();
    assert!(matches!(
        outcome,
        EvalOutcome::Done {
            reason: TerminalReason::Succeeded
        }
    ));
    let histogram = call_histogram(&counts);
    // Inspect durable results through the undecorated handle so verification
    // itself never inflates the measured operation.
    for block in ["first", "second"] {
        let output = inner
            .get_block_output(instance.id, &BlockId::new(block))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(output.output, serde_json::json!({"ok": true}));
    }
    assert_eq!(counts.calls("claim_due_instances"), 1);
    assert_eq!(
        counts.calls("get_placement_policies"),
        0,
        "placement cache must be equally warm in both profiles"
    );
    assert_eq!(counts.calls("ensure_instance_run_started_claimed"), 1);
    assert!(
        counts.calls("get_instance") > 0,
        "fresh claim/state reads remain in the measurement"
    );
    assert_eq!(
        counts.calls("dispatch_effect_receipt_owned"),
        if effectful { 2 } else { 0 },
        "native effect fences remain when required"
    );
    assert!(
        counts.calls("verify_instance_claim") >= 2,
        "dispatch claim checks remain"
    );
    histogram
}

#[tokio::test]
async fn complete_claim_and_evaluator_call_profiles_save_only_duplicate_injection_read() {
    for (shape, composite, effectful) in [
        ("linear-tree/noop", false, false),
        ("parallel-tree/noop", true, false),
        ("linear-tree/native-effect", false, true),
        ("parallel-tree/native-effect", true, true),
    ] {
        let mut source_before = measure_claim_and_evaluation(composite, effectful, false).await;
        let after = measure_claim_and_evaluation(composite, effectful, true).await;
        report_calls(&format!("{shape}/source-before-model"), &source_before);
        report_calls(&format!("{shape}/preloaded-after"), &after);
        assert_eq!(source_before["get_injected_blocks"], 2);
        assert_eq!(after["get_injected_blocks"], 1);
        assert_eq!(
            source_before.values().sum::<u64>(),
            after.values().sum::<u64>() + 1
        );
        *source_before.get_mut("get_injected_blocks").unwrap() -= 1;
        // Compare every method, including context, output, continuity, effect,
        // tree and ownership calls; saving a read must not remove a fence.
        assert_eq!(
            source_before, after,
            "unexpected full-path call-profile change for {shape}"
        );
    }
}

#[tokio::test]
async fn production_tick_call_profiles_cover_flat_and_composite_workflows() {
    for (shape, composite, effectful) in [
        ("linear-flat/noop", false, false),
        ("parallel-tree/noop", true, false),
        ("linear-flat/native-effect", false, true),
        ("parallel-tree/native-effect", true, true),
    ] {
        let inner: Arc<dyn StorageBackend> = Arc::new(
            orch8_storage::sqlite::SqliteStorage::in_memory()
                .await
                .unwrap(),
        );
        let sequence = query_workflow(composite, effectful);
        inner.create_sequence(&sequence).await.unwrap();
        let instance = InstanceBuilder::for_sequence(&sequence).due_now().build();
        inner.create_instance(&instance).await.unwrap();
        let (storage, counts) = FaultStorage::wrap(Arc::clone(&inner));
        let handlers = Arc::new(counting_handlers());
        let semaphore = Arc::new(tokio::sync::Semaphore::new(1));
        let config = orch8_types::config::SchedulerConfig::default();
        let cache = Arc::new(crate::sequence_cache::SequenceCache::new(
            16,
            std::time::Duration::from_secs(60),
        ));
        let cancel = tokio_util::sync::CancellationToken::new();
        crate::scheduler::tick_once(&storage, &handlers, &semaphore, &config, &cache, &cancel)
            .await
            .unwrap();
        let histogram = call_histogram(&counts);
        report_calls(&format!("{shape}/full-production-tick-after"), &histogram);
        assert_eq!(
            inner
                .get_instance(instance.id)
                .await
                .unwrap()
                .unwrap()
                .state,
            InstanceState::Completed
        );
        for block in ["first", "second"] {
            assert_eq!(
                inner
                    .get_block_output(instance.id, &BlockId::new(block))
                    .await
                    .unwrap()
                    .unwrap()
                    .output,
                serde_json::json!({"ok": true})
            );
        }
        assert_eq!(counts.calls("claim_due_instances"), 1);
        assert_eq!(
            counts.calls("get_injected_blocks"),
            1,
            "scheduler and evaluator must share merged blocks"
        );
        assert_eq!(
            counts.calls("dispatch_effect_receipt_owned"),
            if effectful { 2 } else { 0 }
        );
        assert!(counts.calls("verify_instance_claim") >= 2);
        assert!(
            counts.calls("apply_instance_tx") > 0,
            "terminal snapshot/events commit is included"
        );
        assert_eq!(
            counts.calls("update_instance_state"),
            0,
            "measurement cannot bypass lifecycle guards"
        );
        if composite {
            assert!(
                counts.calls("get_execution_tree") > 0,
                "composite path must really evaluate its tree"
            );
        } else {
            assert_eq!(
                counts.calls("get_execution_tree"),
                0,
                "linear measurement must use the actual flat fast path"
            );
        }
    }
}
