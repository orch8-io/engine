//! Ownership deactivation is narrow, atomic and bound to the original run.
use chrono::Utc;
use orch8_storage::{
    backend_test,
    ownership_parking::OwnershipPark,
    testing::{
        backends::{RawPool, TestBackend},
        faulty::FaultStorage,
        fixtures::{InstanceBuilder, SequenceBuilder},
    },
};
use orch8_types::{
    continuity::{ContinuityExecution, ContinuityId, ExecutionEpoch, OwnershipState, RuntimeId},
    instance::{InstanceState, TaskInstance},
};
use serde_json::{Value, json};

async fn seed(
    b: &TestBackend,
    state: OwnershipState,
    moved: bool,
) -> (TaskInstance, OwnershipPark) {
    let sequence = SequenceBuilder::new("ownership-parking")
        .name(&format!("parking-{}", uuid::Uuid::now_v7()))
        .step("work", "noop")
        .build();
    b.storage.create_sequence(&sequence).await.unwrap();
    let mut source = InstanceBuilder::for_sequence(&sequence)
        .due_now()
        .data(json!({"secret":"parking-private-canary"}))
        .build();
    source.context.runtime.run_id = Some("original-run".into());
    b.storage.create_instance(&source).await.unwrap();
    let running = b
        .storage
        .claim_due_instances(Utc::now() + chrono::Duration::seconds(1), 1, 0)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(running.id, source.id);
    let mut owner = ContinuityExecution {
        continuity_id: ContinuityId::new(),
        tenant_id: source.tenant_id.clone(),
        current_instance_id: source.id,
        owner_runtime_id: RuntimeId::new(),
        epoch: ExecutionEpoch::initial(),
        state,
        updated_at: Utc::now(),
    };
    b.storage
        .continuity()
        .unwrap()
        .create_continuity_execution(&owner)
        .await
        .unwrap();
    if moved {
        let target = InstanceBuilder::for_sequence(&sequence)
            .state(InstanceState::Paused)
            .build();
        b.storage.create_instance(&target).await.unwrap();
        let mut next = owner.clone();
        next.current_instance_id = target.id;
        next.owner_runtime_id = RuntimeId::new();
        next.epoch = owner.epoch.checked_next().unwrap();
        next.updated_at = Utc::now();
        assert!(
            b.storage
                .continuity()
                .unwrap()
                .cas_continuity_owner(
                    &source.tenant_id,
                    owner.continuity_id,
                    owner.epoch,
                    owner.owner_runtime_id,
                    &next
                )
                .await
                .unwrap()
        );
        owner = next;
    }
    let command = OwnershipPark {
        tenant_id: source.tenant_id,
        instance_id: source.id,
        claim_token: running.claimed_at.unwrap(),
        run_id: running.context.runtime.run_id.clone(),
        observed_owner: owner,
        recheck_at: Utc::now() + chrono::Duration::seconds(30),
    };
    (running, command)
}
async fn raw_context(b: &TestBackend, id: orch8_types::ids::InstanceId) -> Value {
    match &b.raw {
        RawPool::Sqlite(pool) => serde_json::from_str(
            &sqlx::query_scalar::<_, String>("SELECT context FROM task_instances WHERE id=?1")
                .bind(id.to_string())
                .fetch_one(pool)
                .await
                .unwrap(),
        )
        .unwrap(),
        #[cfg(feature = "postgres")]
        RawPool::Postgres(pool) => {
            sqlx::query_scalar("SELECT context FROM task_instances WHERE id=$1")
                .bind(id.into_uuid())
                .fetch_one(pool)
                .await
                .unwrap()
        }
    }
}
backend_test!(async fn parking_derives_only_stops_and_preserves_runtime_and_ciphertext(b){
 for (state,moved,target) in [(OwnershipState::Transferring,false,InstanceState::Scheduled),(OwnershipState::Compensating,false,InstanceState::Paused),(OwnershipState::Owned,true,InstanceState::Waiting)] {
  let (source,command)=seed(&b,state,moved).await;let raw=raw_context(&b,source.id).await;
  let (storage,faults)=FaultStorage::wrap(b.storage.clone());
  assert!(storage.continuity().unwrap().park_instance_for_ownership(&command).await.unwrap());
  let current=b.storage.get_instance(source.id).await.unwrap().unwrap();assert_eq!(current.state,target);
  assert_eq!(current.next_fire_at.map(|time|time.timestamp_micros()),if target==InstanceState::Scheduled{Some(command.recheck_at.timestamp_micros())}else{None});
  assert_eq!(serde_json::to_value(&current.context).unwrap(),serde_json::to_value(&source.context).unwrap());assert_eq!(raw_context(&b,source.id).await,raw);
  if b.kind.is_encrypted(){assert!(!raw.to_string().contains("parking-private-canary"));}
  assert!(b.storage.get_all_outputs(source.id).await.unwrap().is_empty());
  let audits=b.storage.list_audit_log(source.id,100).await.unwrap();assert!(audits.iter().any(|entry|entry.details["source"]=="ownership_parking"));
  assert_eq!(faults.calls("park_instance_for_ownership"),1);
 }
});
backend_test!(async fn parking_rejects_stale_owner_claim_run_and_restored_authority(b){
 let (source,command)=seed(&b,OwnershipState::Transferring,false).await;
 let events=b.storage.list_instance_events(&source.tenant_id,source.id,0,100).await.unwrap().len();
 for altered in [OwnershipPark{claim_token:command.claim_token+chrono::Duration::seconds(1),..command.clone()},OwnershipPark{run_id:Some("replacement-run".into()),..command.clone()}] {
  assert!(!b.storage.continuity().unwrap().park_instance_for_ownership(&altered).await.unwrap());
 }
 let mut stale=command.clone();stale.observed_owner.updated_at+=chrono::Duration::seconds(1);assert!(!b.storage.continuity().unwrap().park_instance_for_ownership(&stale).await.unwrap());
 let mut restored=command.observed_owner.clone();restored.state=OwnershipState::Owned;restored.epoch=restored.epoch.checked_next().unwrap();restored.updated_at=Utc::now();
 assert!(b.storage.continuity().unwrap().cas_continuity_owner(&source.tenant_id,restored.continuity_id,command.observed_owner.epoch,command.observed_owner.owner_runtime_id,&restored).await.unwrap());
 assert!(!b.storage.continuity().unwrap().park_instance_for_ownership(&command).await.unwrap());
 let local=OwnershipPark{observed_owner:restored,..command};assert!(!b.storage.continuity().unwrap().park_instance_for_ownership(&local).await.unwrap());
 let current=b.storage.get_instance(source.id).await.unwrap().unwrap();assert_eq!(current.state,InstanceState::Running);assert_eq!(current.updated_at,source.updated_at);
 assert_eq!(serde_json::to_value(current.context).unwrap(),serde_json::to_value(source.context).unwrap());
 assert_eq!(b.storage.list_instance_events(&source.tenant_id,source.id,0,100).await.unwrap().len(),events);
});
backend_test!(async fn parking_rejects_readonly_history_even_with_matching_claim(b){
 let (source,command)=seed(&b,OwnershipState::Transferring,false).await;let migration=uuid::Uuid::now_v7();
 match &b.raw {
  RawPool::Sqlite(pool)=>{sqlx::query("INSERT INTO readonly_instance_history(instance_id,migration_id) VALUES(?1,?2)").bind(source.id.to_string()).bind(migration.to_string()).execute(pool).await.unwrap();},
  #[cfg(feature="postgres")]
  RawPool::Postgres(pool)=>{sqlx::query("INSERT INTO readonly_instance_history(instance_id,migration_id) VALUES($1,$2)").bind(source.id.into_uuid()).bind(migration).execute(pool).await.unwrap();},
 }
 assert!(!b.storage.continuity().unwrap().park_instance_for_ownership(&command).await.unwrap());
 let current=b.storage.get_instance(source.id).await.unwrap().unwrap();assert_eq!(current.state,source.state);assert_eq!(current.updated_at,source.updated_at);
});

backend_test!(async fn current_owned_namespace_supersedes_an_unchanged_historical_parking_observation(b) {
    let (source, command) = seed(&b, OwnershipState::Owned, true).await;
    // A supplied observation can still be byte-for-byte current while another
    // namespace enrolls this physical instance as its new local owner.
    let local = ContinuityExecution {
        tenant_id: source.tenant_id.clone(),
        continuity_id: ContinuityId::new(),
        current_instance_id: source.id,
        owner_runtime_id: RuntimeId::new(),
        epoch: ExecutionEpoch::initial(),
        state: OwnershipState::Owned,
        updated_at: Utc::now(),
    };
    b.storage.continuity().unwrap().create_continuity_execution(&local).await.unwrap();
    let before = b.storage.get_instance(source.id).await.unwrap().unwrap();
    let audits = serde_json::to_value(b.storage.list_audit_log(source.id, 100).await.unwrap()).unwrap();
    let events = serde_json::to_value(b.storage.list_instance_events(&source.tenant_id, source.id, 0, 100).await.unwrap()).unwrap();
    assert!(!b.storage.continuity().unwrap().park_instance_for_ownership(&command).await.unwrap(), "an unchanged historical owner cannot park a newly owned local namespace");
    let after = b.storage.get_instance(source.id).await.unwrap().unwrap();
    assert_eq!(serde_json::to_value(after).unwrap(), serde_json::to_value(before).unwrap());
    assert_eq!(serde_json::to_value(b.storage.list_audit_log(source.id, 100).await.unwrap()).unwrap(), audits);
    assert_eq!(serde_json::to_value(b.storage.list_instance_events(&source.tenant_id, source.id, 0, 100).await.unwrap()).unwrap(), events);
    assert!(b.storage.get_all_outputs(source.id).await.unwrap().is_empty());
});
