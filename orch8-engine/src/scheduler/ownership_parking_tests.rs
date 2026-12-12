//! Scheduler parking deactivates only the exact observed owner and claim.
use super::*;
use orch8_storage::testing::{
    backends::{BackendKind, TestBackend},
    faulty::FaultStorage,
};
use orch8_types::continuity::OwnershipState;

async fn backends() -> Vec<TestBackend> {
    TestBackend::all(&BackendKind::ALL).await
}
async fn transfer(b: &TestBackend) -> TaskInstance {
    let (id, _) = seed_fenced_instance(&b.storage, OwnershipState::Transferring, false).await;
    let instance = b.storage.get_instance(id).await.unwrap().unwrap();
    assert!(
        instance.claimed_at.is_some(),
        "parking requires a real persisted execution claim"
    );
    instance
}
async fn assert_unmodified(b: &TestBackend, expected: &TaskInstance, events: usize) {
    let actual = b.storage.get_instance(expected.id).await.unwrap().unwrap();
    assert_eq!(actual.state, expected.state);
    assert_eq!(actual.claimed_at, expected.claimed_at);
    assert_eq!(
        serde_json::to_value(&actual.context).unwrap(),
        serde_json::to_value(&expected.context).unwrap()
    );
    assert_eq!(actual.updated_at, expected.updated_at);
    assert!(
        b.storage
            .get_all_outputs(expected.id)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        b.storage
            .list_instance_events(&expected.tenant_id, expected.id, 0, 100)
            .await
            .unwrap()
            .len(),
        events
    );
}
#[tokio::test]
async fn owner_restored_while_parking_waits_prevents_stale_deferral() {
    for b in backends().await {
        let observed = transfer(&b).await;
        let (wrapped, faults) = FaultStorage::wrap(b.storage.clone());
        let barrier = faults.on("park_instance_for_ownership").times(1).pause();
        let parked = observed.clone();
        let task = tokio::spawn(async move { try_run_process_instance(&wrapped, parked).await });
        tokio::time::timeout(Duration::from_secs(5), barrier.entered())
            .await
            .unwrap();
        let continuity = b.storage.continuity().unwrap();
        let owner = continuity
            .get_continuity_execution_touching_instance(&observed.tenant_id, observed.id)
            .await
            .unwrap()
            .unwrap();
        let mut restored = owner.clone();
        restored.state = OwnershipState::Owned;
        restored.updated_at = Utc::now();
        assert!(
            continuity
                .cas_continuity_owner(
                    &owner.tenant_id,
                    owner.continuity_id,
                    owner.epoch,
                    owner.owner_runtime_id,
                    &restored
                )
                .await
                .unwrap()
        );
        let current = b.storage.get_instance(observed.id).await.unwrap().unwrap();
        let events = b
            .storage
            .list_instance_events(&current.tenant_id, current.id, 0, 100)
            .await
            .unwrap()
            .len();
        barrier.release();
        assert!(matches!(
            task.await.unwrap(),
            Err(EngineError::ClaimLost { .. })
        ));
        assert_unmodified(&b, &current, events).await;
        assert_eq!(
            continuity
                .get_continuity_execution_touching_instance(&observed.tenant_id, observed.id)
                .await
                .unwrap()
                .unwrap(),
            restored
        );
    }
}
#[tokio::test]
async fn replacement_execution_claim_wins_over_pending_nonlocal_parking() {
    for b in backends().await {
        let observed = transfer(&b).await;
        let (wrapped, faults) = FaultStorage::wrap(b.storage.clone());
        let barrier = faults.on("park_instance_for_ownership").times(1).pause();
        let parked = observed.clone();
        let task = tokio::spawn(async move { try_run_process_instance(&wrapped, parked).await });
        tokio::time::timeout(Duration::from_secs(5), barrier.entered())
            .await
            .unwrap();
        let next = Utc::now() + chrono::Duration::seconds(2);
        assert!(
            b.storage
                .conditional_update_claimed_instance_state(
                    observed.id,
                    observed.claimed_at.unwrap(),
                    InstanceState::Running,
                    InstanceState::Scheduled,
                    Some(next)
                )
                .await
                .unwrap()
        );
        let replacement = b
            .storage
            .claim_due_instances(next, 1, 0)
            .await
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(replacement.id, observed.id);
        assert_ne!(replacement.claimed_at, observed.claimed_at);
        let events = b
            .storage
            .list_instance_events(&replacement.tenant_id, replacement.id, 0, 100)
            .await
            .unwrap()
            .len();
        barrier.release();
        assert!(matches!(
            task.await.unwrap(),
            Err(EngineError::ClaimLost { .. })
        ));
        assert_unmodified(&b, &replacement, events).await;
    }
}
#[tokio::test]
async fn replacing_run_identity_with_same_claim_blocks_pending_ownership_parking() {
    for b in backends().await {
        let observed = transfer(&b).await;
        let (wrapped, faults) = FaultStorage::wrap(b.storage.clone());
        let barrier = faults.on("park_instance_for_ownership").times(1).pause();
        let parked = observed.clone();
        let task = tokio::spawn(async move { try_run_process_instance(&wrapped, parked).await });
        tokio::time::timeout(Duration::from_secs(5), barrier.entered())
            .await
            .unwrap();
        b.storage
            .reset_instance_run(observed.id, "replacement-run")
            .await
            .unwrap();
        let replacement = b.storage.get_instance(observed.id).await.unwrap().unwrap();
        assert_eq!(replacement.claimed_at, observed.claimed_at);
        assert_ne!(
            replacement.context.runtime.run_id,
            observed.context.runtime.run_id
        );
        let events = b
            .storage
            .list_instance_events(&replacement.tenant_id, replacement.id, 0, 100)
            .await
            .unwrap()
            .len();
        barrier.release();
        assert!(matches!(
            task.await.unwrap(),
            Err(EngineError::ClaimLost { .. })
        ));
        assert_unmodified(&b, &replacement, events).await;
    }
}
#[tokio::test]
async fn compensating_owner_parks_without_changing_context_or_step_progress() {
    for b in backends().await {
        let (id, _) = seed_fenced_instance(&b.storage, OwnershipState::Compensating, false).await;
        let original = b.storage.get_instance(id).await.unwrap().unwrap();
        try_run_process_instance(&b.storage, original.clone())
            .await
            .unwrap();
        let actual = b.storage.get_instance(id).await.unwrap().unwrap();
        assert_eq!(actual.state, InstanceState::Paused);
        assert_eq!(
            serde_json::to_value(&actual.context).unwrap(),
            serde_json::to_value(&original.context).unwrap()
        );
        assert_eq!(actual.claimed_at, original.claimed_at);
        assert!(actual.next_fire_at.is_none());
        assert!(b.storage.get_all_outputs(id).await.unwrap().is_empty());
    }
}
