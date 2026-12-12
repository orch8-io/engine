//! Human gate persistence must retain the evaluation's original claim.
use chrono::Utc;
use orch8_engine::testing::TestEngine;
use orch8_storage::{
    StorageBackend,
    sqlite::SqliteStorage,
    testing::{
        faulty::FaultStorage,
        fixtures::{SequenceBuilder, step},
    },
};
use orch8_types::{
    ids::{BlockId, InstanceId},
    instance::{InstanceState, TaskInstance},
    output::BlockOutput,
    sequence::BlockDefinition,
    signal::{Signal, SignalType},
};
use serde_json::json;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

#[derive(Clone, Copy)]
enum Boundary {
    Acceptance,
    Context,
    Delivery,
}

async fn replace_gate_owner(store: &dyn StorageBackend, id: InstanceId) -> TaskInstance {
    let old = store.get_instance(id).await.unwrap().unwrap();
    let token = old.claimed_at.unwrap();
    let next = Utc::now() + chrono::Duration::seconds(2);
    assert!(
        store
            .conditional_update_claimed_instance_state(
                id,
                token,
                InstanceState::Running,
                InstanceState::Scheduled,
                Some(next)
            )
            .await
            .unwrap()
    );
    let mut replacement = store
        .claim_due_instances(next, 1, 0)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(replacement.id, id);
    let current = replacement.claimed_at.unwrap();
    assert_ne!(current, token);
    // The replacement accepted the gate, completed its handler, and advanced.
    assert!(
        store
            .save_block_output_claimed(
                &BlockOutput {
                    id: uuid::Uuid::now_v7(),
                    instance_id: id,
                    block_id: BlockId::new("work"),
                    output: json!({"owner":"replacement"}),
                    output_ref: None,
                    output_size: 23,
                    attempt: 0,
                    created_at: Utc::now(),
                },
                current
            )
            .await
            .unwrap()
    );
    replacement.context.data = json!({"owner":"replacement", "work":{"processed":true}});
    replacement.context.runtime.current_step = Some(BlockId::new("next"));
    replacement.context.runtime.current_step_started_at = Some(next);
    assert_eq!(
        store
            .update_instance_context_cas_claimed(
                id,
                &replacement.context,
                replacement.updated_at,
                current
            )
            .await
            .unwrap(),
        Some(true)
    );
    store.get_instance(id).await.unwrap().unwrap()
}

async fn assert_no_stale_writes(
    store: &dyn StorageBackend,
    before: &TaskInstance,
    outputs: &serde_json::Value,
    signals: &serde_json::Value,
    pending: &orch8_types::await_record::AwaitRecord,
) {
    let id = before.id;
    let after = store.get_instance(id).await.unwrap().unwrap();
    assert_eq!(
        serde_json::to_value(&after.context).unwrap(),
        serde_json::to_value(&before.context).unwrap(),
        "stale gate acceptance overwrote replacement handler context"
    );
    assert_eq!(after.updated_at, before.updated_at);
    assert_eq!(
        &serde_json::to_value(store.get_all_outputs(id).await.unwrap()).unwrap(),
        outputs,
        "stale gate appended acceptance after replacement completion"
    );
    assert_eq!(
        &serde_json::to_value(store.get_pending_signals(id).await.unwrap()).unwrap(),
        signals,
        "stale gate consumed a signal owned by the replacement execution"
    );
    assert_eq!(
        store
            .get_current_await(&before.tenant_id, id, &BlockId::new("work"))
            .await
            .unwrap()
            .as_ref(),
        Some(pending),
        "stale gate resolved its await after claim replacement"
    );
    assert_eq!(after.claimed_at, before.claimed_at);
    assert_eq!(after.state, before.state);
}

fn gate_sequence() -> orch8_types::sequence::SequenceDefinition {
    let mut work = step("work", "noop");
    work.wait_for_input = Some(serde_json::from_value(json!({"prompt":"approve"})).unwrap());
    SequenceBuilder::new("gate-handoff")
        .block(BlockDefinition::Step(Box::new(work)))
        .step("next", "noop")
        .build()
}

async fn gate_handoff(boundary: Boundary) {
    let inner: Arc<dyn StorageBackend> = Arc::new(SqliteStorage::in_memory().await.unwrap());
    let (storage, faults) = FaultStorage::wrap(Arc::clone(&inner));
    let boundary_name = match boundary {
        Boundary::Acceptance => "acceptance output",
        Boundary::Context => "response context",
        Boundary::Delivery => "response delivery",
    };
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let engine = Arc::new(
        TestEngine::builder()
            .storage(storage)
            .register("noop", move |_| {
                counted.fetch_add(1, Ordering::SeqCst);
                async { Ok(json!({})) }
            })
            .build()
            .await,
    );
    let sequence = gate_sequence();
    let id = engine.start(&sequence).await;
    // Persist registration before arming the response barrier. Registration
    // and response resolution both use apply_instance_tx; pausing registration
    // would never exercise stale acceptance of a queued human response.
    engine.tick().await;
    assert_eq!(
        inner.get_instance(id).await.unwrap().unwrap().state,
        InstanceState::Waiting
    );
    let pending = inner
        .get_current_await(&sequence.tenant_id, id, &BlockId::new("work"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        pending.status,
        orch8_types::await_record::AwaitStatus::Pending
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    faults.reset_counts();
    // The parked signal sweep first commits Waiting -> Scheduled. The
    // following evaluation reuses the registered await and its second command
    // atomically accepts the reply (await + output + context + signal).
    let pause = faults.on("apply_instance_tx").nth(2).pause();
    inner
        .enqueue_signal(&Signal {
            id: uuid::Uuid::now_v7(),
            instance_id: id,
            signal_type: SignalType::Custom("human_input:work".into()),
            payload: json!({"value":"yes", "await_id":pending.id, "await_generation":pending.generation}),
            delivered: false,
            created_at: Utc::now(),
            delivered_at: None,
        })
        .await
        .unwrap();
    engine.advance(Duration::from_secs(1));
    let old_engine = Arc::clone(&engine);
    let mut old_tick = tokio::spawn(async move {
        // Parked-signal sweeping follows dispatch. The next tick evaluates the
        // already registered gate and reaches its atomic response transaction.
        old_engine.try_tick().await?;
        let ready = old_engine.instance(id).await;
        assert_eq!(ready.state, InstanceState::Scheduled);
        if let Some(at) = ready.next_fire_at.filter(|at| *at > old_engine.now()) {
            old_engine.clock.set(at);
        }
        old_engine.try_tick().await
    });
    tokio::select! {
        () = pause.entered() => {},
        result = &mut old_tick => panic!("tick ended before {boundary_name} transaction: {result:?}"),
        () = tokio::time::sleep(Duration::from_secs(5)) => panic!("gate did not reach {boundary_name} transaction"),
    }
    assert_eq!(faults.calls("apply_instance_tx"), 2);
    let accepting = inner.get_instance(id).await.unwrap().unwrap();
    assert_eq!(
        accepting.state,
        InstanceState::Running,
        "response barrier must follow signal-sweep wake and execution claim"
    );
    assert!(
        accepting.claimed_at.is_some(),
        "acceptance retains its evaluation claim"
    );
    assert_eq!(
        inner
            .get_current_await(&sequence.tenant_id, id, &BlockId::new("work"))
            .await
            .unwrap(),
        Some(pending.clone()),
        "response must be paused before resolving the registered await"
    );
    let before = replace_gate_owner(inner.as_ref(), id).await;
    let outputs = serde_json::to_value(inner.get_all_outputs(id).await.unwrap()).unwrap();
    let signals = serde_json::to_value(inner.get_pending_signals(id).await.unwrap()).unwrap();
    pause.release();
    tokio::time::timeout(Duration::from_secs(5), old_tick)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_no_stale_writes(inner.as_ref(), &before, &outputs, &signals, &pending).await;
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn stale_gate_cannot_append_acceptance_after_replacement_completion() {
    gate_handoff(Boundary::Acceptance).await;
}

#[tokio::test]
async fn stale_gate_cannot_merge_a_response_after_claim_replacement() {
    gate_handoff(Boundary::Context).await;
}

#[tokio::test]
async fn stale_gate_cannot_deliver_a_signal_after_claim_replacement() {
    gate_handoff(Boundary::Delivery).await;
}
