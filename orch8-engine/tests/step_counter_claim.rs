//! A completed old step must not count against a replacement execution.
use chrono::Utc;
use orch8_engine::testing::TestEngine;
use orch8_storage::{
    StorageBackend,
    sqlite::SqliteStorage,
    testing::{
        faulty::{FaultStorage, is_known_method},
        fixtures::{SequenceBuilder, step},
    },
};
use orch8_types::{
    ids::BlockId,
    instance::InstanceState,
    sequence::{BlockDefinition, ParallelDef},
};
use serde_json::json;
use std::{sync::Arc, time::Duration};

async fn stale_counter_cannot_touch_replacement(tree: bool) {
    let inner: Arc<dyn StorageBackend> = Arc::new(SqliteStorage::in_memory().await.unwrap());
    let (storage, faults) = FaultStorage::wrap(Arc::clone(&inner));
    let ordinary = faults.on("increment_total_steps").times(1).pause();
    // This arm becomes active when the claim-bound API is introduced. Keeping
    // both rendezvous points makes the regression exercise the actual write.
    let claimed = is_known_method("increment_total_steps_claimed")
        .then(|| faults.on("increment_total_steps_claimed").times(1).pause());
    let engine = Arc::new(TestEngine::builder().storage(storage).build().await);
    let sequence = if tree {
        SequenceBuilder::new("tree-counter-handoff")
            .block(BlockDefinition::Parallel(Box::new(ParallelDef {
                id: BlockId::new("root"),
                branches: vec![vec![BlockDefinition::Step(Box::new(step("work", "noop")))]],
            })))
            .build()
    } else {
        SequenceBuilder::new("flat-counter-handoff")
            .step("work", "noop")
            .build()
    };
    let id = engine.start(&sequence).await;
    let old_engine = Arc::clone(&engine);
    let mut tick = tokio::spawn(async move { old_engine.try_tick().await });
    tokio::select! {
        () = ordinary.entered() => {},
        () = async {
            if let Some(pause) = &claimed { pause.entered().await; }
            else { std::future::pending::<()>().await; }
        } => {},
        result = &mut tick => panic!("tick ended before counter rendezvous: {result:?}"),
        () = tokio::time::sleep(Duration::from_secs(5)) => panic!("counter rendezvous not reached"),
    }
    let original = inner
        .get_instance(id)
        .await
        .unwrap()
        .unwrap()
        .claimed_at
        .unwrap();
    let next = Utc::now() + chrono::Duration::seconds(2);
    assert!(
        inner
            .conditional_update_claimed_instance_state(
                id,
                original,
                InstanceState::Running,
                InstanceState::Scheduled,
                Some(next)
            )
            .await
            .unwrap()
    );
    inner
        .reset_instance_run(id, "replacement-run")
        .await
        .unwrap();
    let replacement = inner
        .claim_due_instances(next, 1, 0)
        .await
        .unwrap()
        .pop()
        .unwrap();
    let replacement_claim = replacement.claimed_at.unwrap();
    assert_ne!(replacement_claim, original);
    assert!(
        inner
            .merge_context_data_claimed(id, "owner", &json!("replacement"), replacement_claim)
            .await
            .unwrap()
    );
    let before = inner.get_instance(id).await.unwrap().unwrap();
    assert_eq!(before.context.runtime.total_steps_executed, 0);
    ordinary.release();
    if let Some(pause) = claimed {
        pause.release();
    }
    tokio::time::timeout(Duration::from_secs(5), tick)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let after = inner.get_instance(id).await.unwrap().unwrap();
    assert_eq!(
        after.context.runtime.total_steps_executed, 0,
        "old step incremented replacement run"
    );
    assert_eq!(
        serde_json::to_value(&after.context).unwrap(),
        serde_json::to_value(&before.context).unwrap()
    );
    assert_eq!(after.updated_at, before.updated_at);
    assert_eq!(after.claimed_at, before.claimed_at);
    assert_eq!(after.state, before.state);
}

#[tokio::test]
async fn stale_flat_step_counter_cannot_increment_replacement_run() {
    stale_counter_cannot_touch_replacement(false).await;
}

#[tokio::test]
async fn stale_tree_step_counter_cannot_increment_replacement_run() {
    stale_counter_cannot_touch_replacement(true).await;
}

async fn raw_context_data(
    backend: &orch8_storage::testing::backends::TestBackend,
    id: orch8_types::ids::InstanceId,
) -> serde_json::Value {
    use orch8_storage::testing::backends::RawPool;
    let context: serde_json::Value = match &backend.raw {
        RawPool::Sqlite(pool) => {
            let value: String =
                sqlx::query_scalar("SELECT context FROM task_instances WHERE id=?1")
                    .bind(id.to_string())
                    .fetch_one(pool)
                    .await
                    .unwrap();
            serde_json::from_str(&value).unwrap()
        }
        RawPool::Postgres(pool) => {
            sqlx::query_scalar("SELECT context FROM task_instances WHERE id=$1")
                .bind(id.into_uuid())
                .fetch_one(pool)
                .await
                .unwrap()
        }
    };
    context["data"].clone()
}

orch8_storage::backend_test!(async fn native_claimed_counter_preserves_data_and_checks_tenant_claim_and_continuity(b) {
    use orch8_storage::testing::fixtures::InstanceBuilder;
    use orch8_types::{continuity::{ContinuityExecution,ContinuityId,ExecutionEpoch,OwnershipState,RuntimeId},ids::TenantId};
    let sequence=SequenceBuilder::new("native-claimed-counter").step("work","noop").build();
    b.storage.create_sequence(&sequence).await.unwrap();
    let instance=InstanceBuilder::for_sequence(&sequence).due_now().data(json!({"secret":"counter-sensitive-canary"})).build();
    b.storage.create_instance(&instance).await.unwrap();
    let running=b.storage.claim_due_instances(Utc::now()+chrono::Duration::seconds(1),1,0).await.unwrap().pop().unwrap();
    let token=running.claimed_at.unwrap();
    let before=raw_context_data(&b,instance.id).await;
    let (storage,faults)=FaultStorage::wrap(b.storage.clone());
    assert_eq!(storage.increment_total_steps_claimed(&TenantId::unchecked("other-tenant"),instance.id,token).await.unwrap(),None);
    assert_eq!(storage.increment_total_steps_claimed(&instance.tenant_id,instance.id,token+chrono::Duration::seconds(1)).await.unwrap(),None);
    assert_eq!(storage.increment_total_steps_claimed(&instance.tenant_id,instance.id,token).await.unwrap(),Some(1));
    let owner=ContinuityExecution{continuity_id:ContinuityId::new(),tenant_id:instance.tenant_id.clone(),current_instance_id:instance.id,owner_runtime_id:RuntimeId::new(),epoch:ExecutionEpoch::initial(),state:OwnershipState::Owned,updated_at:Utc::now()};
    b.storage.continuity().unwrap().create_continuity_execution(&owner).await.unwrap();
    assert_eq!(storage.increment_total_steps_claimed(&instance.tenant_id,instance.id,token).await.unwrap(),Some(2));
    let mut completed=owner.clone();completed.epoch=owner.epoch.checked_next().unwrap();completed.state=OwnershipState::Completed;
    assert!(b.storage.continuity().unwrap().cas_continuity_owner(&owner.tenant_id,owner.continuity_id,owner.epoch,owner.owner_runtime_id,&completed).await.unwrap());
    assert_eq!(storage.increment_total_steps_claimed(&instance.tenant_id,instance.id,token).await.unwrap(),Some(3));
    let mut transferring=completed.clone();transferring.epoch=completed.epoch.checked_next().unwrap();transferring.state=OwnershipState::Transferring;
    assert!(b.storage.continuity().unwrap().cas_continuity_owner(&owner.tenant_id,owner.continuity_id,completed.epoch,owner.owner_runtime_id,&transferring).await.unwrap());
    let unchanged=b.storage.get_instance(instance.id).await.unwrap().unwrap();
    assert_eq!(storage.increment_total_steps_claimed(&instance.tenant_id,instance.id,token).await.unwrap(),None);
    let current=b.storage.get_instance(instance.id).await.unwrap().unwrap();
    assert_eq!(current.context.runtime.total_steps_executed,3);
    assert_eq!(current.updated_at,unchanged.updated_at);
    assert_eq!(current.context.data,instance.context.data);
    assert_eq!(raw_context_data(&b,instance.id).await,before,"counter patch must preserve exact application data ciphertext");
    if b.kind.is_encrypted(){assert!(!before.to_string().contains("counter-sensitive-canary"));}
    assert_eq!(faults.calls("increment_total_steps_claimed"),6);
});
