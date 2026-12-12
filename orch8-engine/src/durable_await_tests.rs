use super::*;
use orch8_storage::testing::fixtures::{InstanceBuilder, SequenceBuilder, StepBuilder};
use std::sync::Arc;

async fn fixture() -> (
    Arc<dyn StorageBackend>,
    TaskInstance,
    StepDef,
    HumanInputDef,
) {
    let storage: Arc<dyn StorageBackend> = Arc::new(
        orch8_storage::sqlite::SqliteStorage::in_memory()
            .await
            .unwrap(),
    );
    let sequence = SequenceBuilder::new("gated-run")
        .step("gate", "noop")
        .build();
    storage.create_sequence(&sequence).await.unwrap();
    let mut instance = InstanceBuilder::for_sequence(&sequence)
        .due_now()
        .data(serde_json::json!({"keep":true}))
        .build();
    instance.context.runtime.run_id = Some("run-one".into());
    instance.context.runtime.started_at = Some(chrono::Utc::now() - chrono::Duration::seconds(2));
    instance.context.runtime.current_step_started_at = instance.context.runtime.started_at;
    storage.create_instance(&instance).await.unwrap();
    let instance = storage
        .claim_due_instances(chrono::Utc::now(), 1, 0)
        .await
        .unwrap()
        .pop()
        .unwrap();
    let step = StepBuilder::new("gate", "noop").build();
    let human: HumanInputDef =
        serde_json::from_value(serde_json::json!({"store_as":"answer"})).unwrap();
    (storage, instance, step, human)
}

#[tokio::test]
async fn claimed_human_gate_resolves_once_and_rejects_previous_activation_signal() {
    let (storage, instance, step, human) = fixture().await;
    let control = crate::control::ClaimedControl::new(
        storage.as_ref(),
        instance.id,
        instance.claimed_at.unwrap(),
    );
    let wait = register(&control, &instance, &step, &human)
        .await
        .unwrap()
        .unwrap();
    let signal = Signal {
        id: Uuid::now_v7(),
        instance_id: instance.id,
        signal_type: orch8_types::signal::SignalType::Custom("human_input:gate".into()),
        payload: serde_json::json!({"value":"yes","await_id":wait.id,"await_generation":wait.generation}),
        created_at: chrono::Utc::now(),
        delivered: false,
        delivered_at: None,
    };
    storage.enqueue_signal_if_active(&signal).await.unwrap();
    assert!(
        !crate::scheduler::check_human_input_at_with_claim(
            storage.as_ref(),
            &instance,
            &step,
            &human,
            chrono::Utc::now(),
            instance.claimed_at.unwrap()
        )
        .await
        .unwrap()
    );
    assert_eq!(
        storage
            .get_instance(instance.id)
            .await
            .unwrap()
            .unwrap()
            .context
            .data,
        serde_json::json!({"keep":true,"answer":"yes"})
    );
    assert!(
        storage
            .get_pending_signals(instance.id)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        !crate::scheduler::check_human_input_at_with_claim(
            storage.as_ref(),
            &instance,
            &step,
            &human,
            chrono::Utc::now(),
            instance.claimed_at.unwrap()
        )
        .await
        .unwrap()
    );
    assert_eq!(storage.get_all_outputs(instance.id).await.unwrap().len(), 1);
    let mut later = instance.clone();
    later.metadata[ACTIVATION_KEY] = serde_json::json!("node-two:activation-two");
    let next = register(&control, &later, &step, &human)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next.generation, 2);
    let mut stale = signal.clone();
    stale.id = Uuid::now_v7();
    storage.enqueue_signal_if_active(&stale).await.unwrap();
    assert!(
        crate::scheduler::check_human_input_at_with_claim(
            storage.as_ref(),
            &later,
            &step,
            &human,
            chrono::Utc::now(),
            instance.claimed_at.unwrap()
        )
        .await
        .unwrap()
    );
    assert_eq!(storage.get_all_outputs(instance.id).await.unwrap().len(), 1);
    assert_eq!(
        storage
            .get_current_await(&instance.tenant_id, instance.id, &step.id)
            .await
            .unwrap()
            .unwrap()
            .status,
        AwaitStatus::Pending
    );
}

#[tokio::test]
async fn typed_timeout_commits_escalation_output_and_reschedule_together() {
    let (storage, instance, step, mut human) = fixture().await;
    human.timeout = Some(std::time::Duration::from_millis(1));
    human.escalation_handler = Some("follow-up".into());
    assert!(
        crate::scheduler::check_human_input_at_with_claim(
            storage.as_ref(),
            &instance,
            &step,
            &human,
            chrono::Utc::now(),
            instance.claimed_at.unwrap()
        )
        .await
        .unwrap()
    );
    let fresh = storage.get_instance(instance.id).await.unwrap().unwrap();
    assert_eq!(fresh.state, orch8_types::instance::InstanceState::Scheduled);
    assert_eq!(
        storage
            .get_current_await(&instance.tenant_id, instance.id, &step.id)
            .await
            .unwrap()
            .unwrap()
            .status,
        AwaitStatus::TimedOut
    );
    assert_eq!(
        storage
            .get_block_output(instance.id, &step.id)
            .await
            .unwrap()
            .unwrap()
            .output["_escalated"],
        true
    );
    assert!(
        crate::scheduler::check_human_input_at_with_claim(
            storage.as_ref(),
            &instance,
            &step,
            &human,
            chrono::Utc::now(),
            instance.claimed_at.unwrap()
        )
        .await
        .unwrap()
    );
    assert_eq!(storage.get_all_outputs(instance.id).await.unwrap().len(), 1);
}

#[tokio::test]
async fn typed_timeout_failure_commits_diagnostic_and_terminal_state_together() {
    let (storage, instance, step, mut human) = fixture().await;
    human.timeout = Some(std::time::Duration::from_millis(1));
    assert!(matches!(
        crate::scheduler::check_human_input_at_with_claim(
            storage.as_ref(),
            &instance,
            &step,
            &human,
            chrono::Utc::now(),
            instance.claimed_at.unwrap()
        )
        .await,
        Err(EngineError::StepTimeout { .. })
    ));
    assert_eq!(
        storage
            .get_instance(instance.id)
            .await
            .unwrap()
            .unwrap()
            .state,
        orch8_types::instance::InstanceState::Failed
    );
    assert_eq!(
        storage
            .get_current_await(&instance.tenant_id, instance.id, &step.id)
            .await
            .unwrap()
            .unwrap()
            .status,
        AwaitStatus::TimedOut
    );
    assert_eq!(
        storage
            .get_block_output(instance.id, &step.id)
            .await
            .unwrap()
            .unwrap()
            .output_ref
            .as_deref(),
        Some("__error__")
    );
}
