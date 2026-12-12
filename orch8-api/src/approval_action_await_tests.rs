//! Deterministic approval validation/enqueue race, through the real API handler.
use super::*;
use orch8_storage::{
    StorageBackend,
    testing::{
        faulty::FaultStorage,
        fixtures::{InstanceBuilder, SequenceBuilder},
    },
};
use orch8_types::{
    await_record::{AwaitKind, AwaitMutation, AwaitRecord, AwaitStatus},
    ids::BlockId,
    instance_tx::{InstanceChange, InstanceEventKind, InstanceTx, TxExpectation},
};
use std::sync::Arc;

#[tokio::test]
#[allow(clippy::too_many_lines)] // The barrier test keeps both approval generations visible in one fixture.
async fn approval_request_keeps_validated_generation_when_enqueue_is_paused() {
    let inner: Arc<dyn StorageBackend> = Arc::new(
        orch8_storage::sqlite::SqliteStorage::in_memory()
            .await
            .unwrap(),
    );
    let sequence = SequenceBuilder::new("approval-race")
        .step("gate", "noop")
        .build();
    inner.create_sequence(&sequence).await.unwrap();
    let mut instance = InstanceBuilder::for_sequence(&sequence).due_now().build();
    instance.context.runtime.run_id = Some("run".into());
    instance.context.runtime.started_at = Some(Utc::now() - chrono::Duration::seconds(2));
    inner.create_instance(&instance).await.unwrap();
    let instance = inner
        .claim_due_instances(Utc::now(), 1, 0)
        .await
        .unwrap()
        .pop()
        .unwrap();
    let a = AwaitRecord {
        id: Uuid::now_v7(),
        tenant_id: instance.tenant_id.clone(),
        instance_id: instance.id,
        run_id: "run".into(),
        block_id: BlockId::new("gate"),
        activation_id: "a".into(),
        generation: 1,
        kind: AwaitKind::HumanInput,
        status: AwaitStatus::Pending,
        registered_at: instance.context.runtime.started_at.unwrap(),
        deadline_at: None,
        resolved_at: None,
        signal_id: None,
    };
    let command = |changes| InstanceTx {
        instance_id: instance.id,
        tenant_id: instance.tenant_id.clone(),
        operation_id: Uuid::now_v7(),
        expect: TxExpectation::State(InstanceState::Running),
        expected_updated_at: None,
        claim_token: instance.claimed_at,
        changes,
        events: vec![(InstanceEventKind::AwaitRegistered, serde_json::json!({}))],
    };
    inner
        .apply_instance_tx(&command(vec![InstanceChange::Await(
            AwaitMutation::Register(a.clone()),
        )]))
        .await
        .unwrap();
    let token = ApprovalActionToken {
        token_hash: "fixture".into(),
        tenant_id: instance.tenant_id.clone(),
        instance_id: instance.id,
        block_id: a.block_id.clone(),
        choice: "yes".into(),
        channel: orch8_types::approval_link::ApprovalChannel::Email,
        recipient: None,
        verify_secret_ref: None,
        created_at: Utc::now(),
        expires_at: Utc::now() + chrono::Duration::hours(1),
        used_at: None,
    };
    let (wrapped, faults) = FaultStorage::wrap(inner.clone());
    let pause = faults.on("enqueue_signal_if_active").times(1).pause();
    let state = crate::test_harness::test_state(
        wrapped,
        tokio_util::sync::CancellationToken::new(),
        false,
        1024 * 1024,
        None,
    );
    let request = tokio::spawn(async move {
        record_decision(&state, &token, serde_json::json!({"kind":"test"}), None).await
    });
    pause.entered().await;
    // The API has validated A and is blocked before the actual enqueue.
    let mut b = a.clone();
    b.id = Uuid::now_v7();
    b.generation = 2;
    b.activation_id = "b".into();
    b.registered_at = Utc::now();
    inner
        .apply_instance_tx(&command(vec![
            InstanceChange::Await(AwaitMutation::Resolve {
                id: a.id,
                generation: 1,
                status: AwaitStatus::Resolved,
                signal_id: None,
                resolved_at: Utc::now(),
            }),
            InstanceChange::Await(AwaitMutation::Register(b.clone())),
        ]))
        .await
        .unwrap();
    pause.release();
    request.await.unwrap().unwrap();
    assert_eq!(
        faults.calls("get_current_await"),
        1,
        "approval must not reread/rebind a generation after validation"
    );
    let queued = inner.get_pending_signals(instance.id).await.unwrap();
    assert_eq!(queued[0].payload["await_id"], serde_json::json!(a.id));
    assert_eq!(
        inner
            .get_current_await(&instance.tenant_id, instance.id, &a.block_id)
            .await
            .unwrap()
            .unwrap()
            .status,
        AwaitStatus::Pending
    );
    assert!(inner.get_all_outputs(instance.id).await.unwrap().is_empty());
    assert!(
        inner
            .get_instance(instance.id)
            .await
            .unwrap()
            .unwrap()
            .context
            .data
            .get("gate")
            .is_none()
    );
}
