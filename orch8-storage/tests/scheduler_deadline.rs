//! Nearest-deadline hint uses future indexed projections on every backend leg.
use orch8_storage::{
    backend_test,
    testing::fixtures::{InstanceBuilder, SequenceBuilder},
};
use orch8_types::{
    deadline::{DeadlineKind, DeadlineRegistration},
    ids::BlockId,
    instance::InstanceState,
};

backend_test!(async fn nearest_scheduler_deadline_is_future_active_and_projection_scoped(b) {
    let now = chrono::DateTime::<chrono::Utc>::from_timestamp(1_800_000_000,0).unwrap();
    let sequence=SequenceBuilder::new("deadline-hint").step("wait","noop").build();
    b.storage.create_sequence(&sequence).await.unwrap();
    let mut ids=Vec::new();
    for offset in [-1,7,50] {
        let instance=InstanceBuilder::for_sequence(&sequence).state(InstanceState::Waiting).build();
        b.storage.create_instance(&instance).await.unwrap();
        let registration=DeadlineRegistration {activation_id:format!("activation-{offset}"),run_id:None,block_id:BlockId::new("wait"),node_id:None,kind:DeadlineKind::Sla,due_at:now+chrono::Duration::milliseconds(offset)};
        assert!(b.storage.replace_waiting_deadlines(instance.id,&instance.tenant_id,instance.updated_at,&[registration]).await.unwrap());
        ids.push(instance.id);
    }
    assert_eq!(b.storage.next_scheduler_deadline(now).await.unwrap(),Some(now+chrono::Duration::milliseconds(7)));
    assert_eq!(b.storage.next_scheduler_deadline(now+chrono::Duration::milliseconds(8)).await.unwrap(),Some(now+chrono::Duration::milliseconds(50)));
    assert!(b.storage.conditional_update_instance_state(ids[1],InstanceState::Waiting,InstanceState::Scheduled,Some(now)).await.unwrap());
    assert_eq!(b.storage.next_scheduler_deadline(now).await.unwrap(),Some(now+chrono::Duration::milliseconds(50)));
    assert!(b.storage.conditional_update_instance_state(ids[2],InstanceState::Waiting,InstanceState::Scheduled,Some(now)).await.unwrap());
    assert_eq!(b.storage.next_scheduler_deadline(now).await.unwrap(),None,"overdue/unclaimable rows must not create zero-delay hint loops");
});
