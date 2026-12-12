//! Atomic instance commands must retain native ownership and archive immutability.
use chrono::Utc;
use orch8_storage::{
    backend_test,
    restore::{InstanceHistory, InstanceSnapshot},
    testing::{
        backends::TestBackend,
        fixtures::{InstanceBuilder, SequenceBuilder},
    },
};
use orch8_types::{
    continuity::{ContinuityExecution, ContinuityId, ExecutionEpoch, OwnershipState, RuntimeId},
    ids::BlockId,
    instance::{InstanceState, TaskInstance},
    instance_tx::{InstanceChange, InstanceEventKind, InstanceTx, TxExpectation},
    output::BlockOutput,
};
use serde_json::json;
use uuid::Uuid;

fn mutation(instance: &TaskInstance, claim: Option<chrono::DateTime<Utc>>) -> InstanceTx {
    let mut context = instance.context.clone();
    context.data = json!({"secret":"forbidden-new-context"});
    InstanceTx {
        instance_id: instance.id,
        tenant_id: instance.tenant_id.clone(),
        operation_id: Uuid::now_v7(),
        expect: TxExpectation::State(instance.state),
        expected_updated_at: Some(instance.updated_at),
        claim_token: claim,
        changes: vec![
            InstanceChange::Context(context),
            InstanceChange::Output(BlockOutput {
                id: Uuid::now_v7(),
                instance_id: instance.id,
                block_id: BlockId::new("work"),
                output: json!({"secret":"forbidden-output"}),
                output_ref: None,
                output_size: 29,
                attempt: 0,
                created_at: Utc::now(),
            }),
        ],
        events: vec![(
            InstanceEventKind::ContextChanged,
            json!({"secret":"forbidden-event"}),
        )],
    }
}

backend_test!(async fn immutable_archived_instance_rejects_state_preserving_context_and_output_commands(b) {
    let sequence=SequenceBuilder::new("archive-tx-authority").step("work","noop").build();
    b.storage.create_sequence(&sequence).await.unwrap();
    let instance=InstanceBuilder::for_sequence(&sequence).state(InstanceState::Completed).data(json!({"secret":"original-archive"})).build();
    assert!(b.storage.restore_instance_snapshot_with_history(&InstanceSnapshot{instance:instance.clone(),nodes:vec![],outputs:vec![],payloads:vec![]},&InstanceHistory{read_only_migration:Some(Uuid::now_v7()),..InstanceHistory::default()}).await.unwrap());
    let before=b.storage.get_instance(instance.id).await.unwrap().unwrap();
    let events=b.storage.list_instance_events(&instance.tenant_id,instance.id,0,100).await.unwrap().len();
    assert!(b.storage.apply_instance_tx(&mutation(&before,None)).await.is_err(),"archived state-preserving mutation must reject");
    let after=b.storage.get_instance(instance.id).await.unwrap().unwrap();
    assert_eq!(after.context.data,before.context.data);
    assert_eq!(after.updated_at,before.updated_at);
    assert!(b.storage.get_all_outputs(instance.id).await.unwrap().is_empty());
    assert_eq!(b.storage.list_instance_events(&instance.tenant_id,instance.id,0,100).await.unwrap().len(),events);
});

async fn reject_nonlocal_owner(b: &TestBackend, moved: bool) {
    let sequence = SequenceBuilder::new("nonlocal-tx-authority")
        .step("work", "noop")
        .build();
    b.storage.create_sequence(&sequence).await.unwrap();
    let instance = InstanceBuilder::for_sequence(&sequence).due_now().build();
    let destination = InstanceBuilder::for_sequence(&sequence)
        .state(InstanceState::Paused)
        .build();
    b.storage.create_instance(&instance).await.unwrap();
    b.storage.create_instance(&destination).await.unwrap();
    let running = b
        .storage
        .claim_due_instances(Utc::now() + chrono::Duration::seconds(1), 1, 0)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(running.id, instance.id);
    let owner = ContinuityExecution {
        tenant_id: instance.tenant_id.clone(),
        continuity_id: ContinuityId::new(),
        current_instance_id: instance.id,
        owner_runtime_id: RuntimeId::new(),
        epoch: ExecutionEpoch::initial(),
        state: OwnershipState::Owned,
        updated_at: Utc::now(),
    };
    b.storage
        .continuity()
        .unwrap()
        .create_continuity_execution(&owner)
        .await
        .unwrap();
    let committed = mutation(&running, running.claimed_at);
    let receipt = b.storage.apply_instance_tx(&committed).await.unwrap();
    let mut next = owner.clone();
    next.epoch = owner.epoch.checked_next().unwrap();
    next.updated_at = Utc::now();
    if moved {
        next.current_instance_id = destination.id;
        next.owner_runtime_id = RuntimeId::new();
    } else {
        next.state = OwnershipState::Transferring;
    }
    assert!(
        b.storage
            .continuity()
            .unwrap()
            .cas_continuity_owner(
                &owner.tenant_id,
                owner.continuity_id,
                owner.epoch,
                owner.owner_runtime_id,
                &next
            )
            .await
            .unwrap()
    );
    let replay = b.storage.apply_instance_tx(&committed).await.unwrap();
    assert!(
        replay.replayed,
        "committed receipt must survive authority loss"
    );
    assert_eq!(replay.version, receipt.version);
    let before = b.storage.get_instance(instance.id).await.unwrap().unwrap();
    let outputs =
        serde_json::to_value(b.storage.get_all_outputs(instance.id).await.unwrap()).unwrap();
    let events = b
        .storage
        .list_instance_events(&instance.tenant_id, instance.id, 0, 100)
        .await
        .unwrap()
        .len();
    assert!(
        b.storage
            .apply_instance_tx(&mutation(&before, running.claimed_at))
            .await
            .is_err(),
        "stale native claim cannot mutate a nonlocal owner"
    );
    let after = b.storage.get_instance(instance.id).await.unwrap().unwrap();
    assert_eq!(after.context.data, before.context.data);
    assert_eq!(after.updated_at, before.updated_at);
    assert_eq!(
        serde_json::to_value(b.storage.get_all_outputs(instance.id).await.unwrap()).unwrap(),
        outputs
    );
    assert_eq!(
        b.storage
            .list_instance_events(&instance.tenant_id, instance.id, 0, 100)
            .await
            .unwrap()
            .len(),
        events
    );
}
backend_test!(async fn transferring_owner_rejects_new_instance_commands_but_replays_committed_receipts(b) {
    reject_nonlocal_owner(&b,false).await;
});
backend_test!(async fn departed_owner_rejects_new_instance_commands_but_replays_committed_receipts(b) {
    reject_nonlocal_owner(&b,true).await;
});
