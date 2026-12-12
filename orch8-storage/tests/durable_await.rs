//! Run identity, generation, and atomic human-gate completion on all backend legs.
use chrono::Utc;
use orch8_storage::backend_test;
use orch8_storage::testing::fixtures::{InstanceBuilder, SequenceBuilder};
use orch8_types::{
    await_record::{AwaitKind, AwaitMutation, AwaitRecord, AwaitStatus},
    ids::BlockId,
    instance::InstanceState,
    instance_tx::{InstanceChange, InstanceEventKind, InstanceTx, TxExpectation},
    signal::{Signal, SignalType},
};
use serde_json::json;
use uuid::Uuid;

fn command(
    instance: &orch8_types::instance::TaskInstance,
    changes: Vec<InstanceChange>,
) -> InstanceTx {
    InstanceTx {
        instance_id: instance.id,
        tenant_id: instance.tenant_id.clone(),
        operation_id: Uuid::now_v7(),
        expect: TxExpectation::State(InstanceState::Running),
        expected_updated_at: None,
        claim_token: instance.claimed_at,
        changes,
        events: vec![(InstanceEventKind::AwaitResolved, json!({}))],
    }
}
fn registration(
    instance: &orch8_types::instance::TaskInstance,
    generation: u64,
    activation: &str,
) -> AwaitRecord {
    AwaitRecord {
        id: Uuid::now_v7(),
        tenant_id: instance.tenant_id.clone(),
        instance_id: instance.id,
        run_id: instance.context.runtime.run_id.clone().unwrap(),
        block_id: BlockId::new("gate"),
        activation_id: activation.into(),
        generation,
        kind: AwaitKind::HumanInput,
        status: AwaitStatus::Pending,
        registered_at: Utc::now(),
        deadline_at: None,
        resolved_at: None,
        signal_id: None,
    }
}

backend_test!(async fn await_generation_rejects_stale_response_without_partial_output_or_signal(b) {
    let sequence=SequenceBuilder::new("await-tenant").step("gate","noop").build();
    b.storage.create_sequence(&sequence).await.unwrap();
    let mut instance=InstanceBuilder::for_sequence(&sequence).due_now().data(json!({"keep":true})).build();
    instance.context.runtime.run_id=Some("run-one".into());
    b.storage.create_instance(&instance).await.unwrap();
    let instance=b.storage.claim_due_instances(Utc::now(),1,0).await.unwrap().pop().unwrap();
    let first=registration(&instance,1,"activation-one");
    let register=command(&instance,vec![InstanceChange::Await(AwaitMutation::Register(first.clone()))]);
    b.storage.apply_instance_tx(&register).await.unwrap();
    assert!(b.storage.apply_instance_tx(&register).await.unwrap().replayed);
    let second=registration(&instance,2,"activation-two");
    b.storage.apply_instance_tx(&command(&instance,vec![InstanceChange::Await(AwaitMutation::Register(second.clone()))])).await.unwrap();
    let mut signal=Signal {id:Uuid::now_v7(),instance_id:instance.id,signal_type:SignalType::Custom("human_input:gate".into()),
        payload:json!({"value":"yes","await_id":first.id,"await_generation":1}),delivered:false,created_at:Utc::now(),delivered_at:None};
    b.storage.enqueue_signal_if_active(&signal).await.unwrap();
    let mut output=orch8_types::output::BlockOutput {id:signal.id,instance_id:instance.id,block_id:BlockId::new("gate"),output:json!({"value":"yes"}),output_ref:None,output_size:15,attempt:0,created_at:signal.created_at};
    let stale=command(&instance,vec![InstanceChange::Output(output.clone()),InstanceChange::MergeContextData {key:"answer".into(),value:json!("yes")},
        InstanceChange::Await(AwaitMutation::Resolve {id:first.id,generation:1,status:AwaitStatus::Resolved,signal_id:Some(signal.id),resolved_at:signal.created_at})]);
    assert!(b.storage.apply_instance_tx(&stale).await.is_err());
    assert!(b.storage.get_block_output(instance.id,&output.block_id).await.unwrap().is_none());
    assert!(b.storage.get_instance(instance.id).await.unwrap().unwrap().context.data.get("answer").is_none());
    assert_eq!(b.storage.get_pending_signals(instance.id).await.unwrap().len(),1);
    b.storage.mark_signal_delivered(signal.id).await.unwrap();
    signal.id=Uuid::now_v7();
    signal.payload=json!({"value":"yes","await_id":second.id,"await_generation":2});
    signal.created_at=Utc::now();
    output.id=signal.id;
    output.created_at=signal.created_at;
    b.storage.enqueue_signal_if_active(&signal).await.unwrap();
    let accepted=command(&instance,vec![InstanceChange::Await(AwaitMutation::Resolve {id:second.id,generation:2,status:AwaitStatus::Resolved,signal_id:Some(signal.id),resolved_at:signal.created_at}),InstanceChange::Output(output.clone()),InstanceChange::MergeContextData {key:"answer".into(),value:json!("yes")}]);
    let (one,two)=tokio::join!(b.storage.apply_instance_tx(&accepted),b.storage.apply_instance_tx(&accepted));
    let one=one.unwrap();let two=two.unwrap();
    assert_ne!(one.replayed,two.replayed);
    assert!(b.storage.apply_instance_tx(&accepted).await.unwrap().replayed);
    assert!(b.storage.get_pending_signals(instance.id).await.unwrap().is_empty());
    assert_eq!(b.storage.get_all_outputs(instance.id).await.unwrap().len(),1);
    let fresh=b.storage.get_instance(instance.id).await.unwrap().unwrap();
    assert_eq!(fresh.context.data,json!({"keep":true,"answer":"yes"}));
    assert_eq!(b.storage.get_current_await(&instance.tenant_id,instance.id,&output.block_id).await.unwrap().unwrap().status,AwaitStatus::Resolved);
    assert!(b.storage.get_current_await(&orch8_types::ids::TenantId::unchecked("foreign"),instance.id,&output.block_id).await.unwrap().is_none());
    output.id=Uuid::now_v7();
    let conflict=command(&instance,vec![InstanceChange::Await(AwaitMutation::Resolve {id:second.id,generation:2,status:AwaitStatus::Resolved,signal_id:None,resolved_at:signal.created_at}),InstanceChange::Output(output)]);
    assert!(b.storage.apply_instance_tx(&conflict).await.is_err());
    assert_eq!(b.storage.get_all_outputs(instance.id).await.unwrap().len(),1);
});

backend_test!(async fn terminal_and_timeout_fence_pending_awaits(b) {
    let sequence=SequenceBuilder::new("await-timeout").step("gate","noop").build();
    b.storage.create_sequence(&sequence).await.unwrap();
    let mut instance=InstanceBuilder::for_sequence(&sequence).due_now().build();
    instance.context.runtime.run_id=Some("timeout-run".into());
    b.storage.create_instance(&instance).await.unwrap();
    let instance=b.storage.claim_due_instances(Utc::now(),1,0).await.unwrap().pop().unwrap();
    let mut wait=registration(&instance,1,"timeout-activation");
    wait.deadline_at=Some(Utc::now()-chrono::Duration::seconds(1));
    b.storage.apply_instance_tx(&command(&instance,vec![InstanceChange::Await(AwaitMutation::Register(wait.clone()))])).await.unwrap();
    let late=command(&instance,vec![InstanceChange::Await(AwaitMutation::Resolve {id:wait.id,generation:1,status:AwaitStatus::Resolved,signal_id:None,resolved_at:Utc::now()})]);
    assert!(b.storage.apply_instance_tx(&late).await.is_err());
    b.storage.conditional_update_claimed_instance_state(instance.id,instance.claimed_at.unwrap(),InstanceState::Running,InstanceState::Cancelled,None).await.unwrap();
    let stored=b.storage.get_current_await(&instance.tenant_id,instance.id,&wait.block_id).await.unwrap().unwrap();
    assert_eq!(stored.status,AwaitStatus::Cancelled);
    assert!(b.storage.apply_instance_tx(&late).await.is_err());
});
