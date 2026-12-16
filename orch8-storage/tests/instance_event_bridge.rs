use chrono::Utc;
use orch8_storage::{
    backend_test,
    testing::{
        backends::RawPool,
        fixtures::{InstanceBuilder, SequenceBuilder},
    },
};
use orch8_types::{
    ids::BlockId,
    instance::InstanceState,
    instance_tx::{InstanceChange, InstanceEventKind, InstanceTx, TxExpectation},
    output::BlockOutput,
};
use serde_json::json;
use uuid::Uuid;

fn output(instance_id: orch8_types::ids::InstanceId) -> BlockOutput {
    BlockOutput {
        id: Uuid::now_v7(),
        instance_id,
        block_id: BlockId::new("step"),
        output: json!({"value":"secret-output-body"}),
        output_ref: None,
        output_size: 32,
        attempt: 0,
        created_at: Utc::now(),
    }
}

backend_test!(async fn compatibility_writers_append_atomic_contiguous_routing_only_events(b) {
    let sequence=SequenceBuilder::new("compat-events").build();b.storage.create_sequence(&sequence).await.unwrap();let instance=InstanceBuilder::for_sequence(&sequence).build();b.storage.create_instance(&instance).await.unwrap();
    b.storage.save_block_output(&output(instance.id)).await.unwrap();
    let mut context=instance.context.clone();context.data=json!({"value":"secret-context-body"});b.storage.update_instance_context(instance.id,&context).await.unwrap();
    assert!(b.storage.conditional_update_instance_state(instance.id,InstanceState::Scheduled,InstanceState::Paused,None).await.unwrap());
    assert!(!b.storage.conditional_update_instance_state(instance.id,InstanceState::Scheduled,InstanceState::Failed,None).await.unwrap());
    assert!(b.storage.conditional_update_instance_state(instance.id,InstanceState::Paused,InstanceState::Scheduled,None).await.unwrap());
    let claims=b.storage.claim_due_instances(Utc::now(),1,0).await.unwrap();assert_eq!(claims.len(),1);let claimed=&claims[0];
    assert!(b.storage.conditional_update_claimed_instance_state(instance.id,claimed.claimed_at.unwrap(),InstanceState::Running,InstanceState::Waiting,None).await.unwrap());
    let events=b.storage.list_instance_events(&instance.tenant_id,instance.id,0,100).await.unwrap();
    assert_eq!(events.len(),6);assert_eq!(events.iter().map(|e|e.sequence).collect::<Vec<_>>(),(1..=6).collect::<Vec<_>>());
    assert_eq!(events[0].kind,InstanceEventKind::OutputSaved);assert_eq!(events[1].kind,InstanceEventKind::ContextChanged);
    assert_eq!(events.iter().filter(|e|e.kind==InstanceEventKind::StateChanged).count(),4);
    let records=serde_json::to_string(&events).unwrap();assert!(!records.contains("secret-output-body"));assert!(!records.contains("secret-context-body"));
    assert!(b.storage.list_instance_events(&orch8_types::ids::TenantId::unchecked("foreign"),instance.id,0,100).await.unwrap().is_empty());
});

backend_test!(async fn explicit_instance_tx_suppresses_bridge_duplicates_and_rollback_clears_marker(b) {
    let sequence=SequenceBuilder::new("explicit-events").build();b.storage.create_sequence(&sequence).await.unwrap();let instance=InstanceBuilder::for_sequence(&sequence).build();b.storage.create_instance(&instance).await.unwrap();
    let instance = b.storage.get_instance(instance.id).await.unwrap().unwrap();
    let saved=output(instance.id);let mut context=instance.context.clone();context.data=json!({"secret":"inside-command"});
    let command=InstanceTx { instance_id:instance.id,tenant_id:instance.tenant_id.clone(),operation_id:Uuid::now_v7(),expect:TxExpectation::State(InstanceState::Scheduled),expected_updated_at:Some(instance.updated_at),claim_token:None,
        changes:vec![InstanceChange::Output(saved.clone()),InstanceChange::Context(context),InstanceChange::State { state:InstanceState::Paused,next_fire_at:None }],events:vec![(InstanceEventKind::OutputSaved,json!({"block_id":"step"})),(InstanceEventKind::StateChanged,json!({"to":"paused"}))] };
    let applied=b.storage.apply_instance_tx(&command).await.unwrap();assert_eq!(applied.last_sequence,2);assert!(b.storage.apply_instance_tx(&command).await.unwrap().replayed);
    let mut failed=command.clone();failed.operation_id=Uuid::now_v7();failed.expect=TxExpectation::Version(applied.version);failed.expected_updated_at=None;failed.changes=vec![InstanceChange::Output(saved),InstanceChange::State { state:InstanceState::Scheduled,next_fire_at:None }];
    assert!(b.storage.apply_instance_tx(&failed).await.is_err(),"duplicate output aborts after marker acquisition");
    assert!(b.storage.conditional_update_instance_state(instance.id,InstanceState::Paused,InstanceState::Scheduled,None).await.unwrap(),"rollback must not retain the suppression marker");
    let events=b.storage.list_instance_events(&instance.tenant_id,instance.id,0,100).await.unwrap();assert_eq!(events.len(),3);assert_eq!(events[2].sequence,3);assert_eq!(events[2].payload["source"],"storage_compat");
    let markers:i64=match &b.raw { RawPool::Sqlite(pool)=>sqlx::query_scalar("SELECT COUNT(*) FROM instance_tx_active").fetch_one(pool).await.unwrap(),#[cfg(feature="postgres")] RawPool::Postgres(pool)=>sqlx::query_scalar("SELECT COUNT(*) FROM instance_tx_active").fetch_one(pool).await.unwrap() };assert_eq!(markers,0);
});

backend_test!(async fn bridge_event_failure_rolls_back_legacy_snapshot_output_and_sequence(b) {
    let sequence=SequenceBuilder::new("rollback-events").build();b.storage.create_sequence(&sequence).await.unwrap();let instance=InstanceBuilder::for_sequence(&sequence).build();b.storage.create_instance(&instance).await.unwrap();let saved=output(instance.id);
    match &b.raw {
        RawPool::Sqlite(pool)=>{sqlx::raw_sql("CREATE TRIGGER reject_bridge_event BEFORE INSERT ON instance_events BEGIN SELECT RAISE(ABORT,'injected event failure'); END;").execute(pool).await.unwrap();},
        #[cfg(feature="postgres")] RawPool::Postgres(pool)=>{sqlx::raw_sql("CREATE FUNCTION reject_bridge_event() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected event failure'; END $$; CREATE TRIGGER reject_bridge_event BEFORE INSERT ON instance_events FOR EACH ROW EXECUTE FUNCTION reject_bridge_event();").execute(pool).await.unwrap();},
    }
    assert!(b.storage.save_block_output(&saved).await.is_err());assert!(b.storage.get_block_output(instance.id,&saved.block_id).await.unwrap().is_none());
    assert!(b.storage.conditional_update_instance_state(instance.id,InstanceState::Scheduled,InstanceState::Paused,None).await.is_err());assert_eq!(b.storage.get_instance(instance.id).await.unwrap().unwrap().state,InstanceState::Scheduled);
    assert!(b.storage.list_instance_events(&instance.tenant_id,instance.id,0,100).await.unwrap().is_empty());
    match &b.raw {RawPool::Sqlite(pool)=>{sqlx::raw_sql("DROP TRIGGER reject_bridge_event;").execute(pool).await.unwrap();},#[cfg(feature="postgres")] RawPool::Postgres(pool)=>{sqlx::raw_sql("DROP TRIGGER reject_bridge_event ON instance_events;DROP FUNCTION reject_bridge_event();").execute(pool).await.unwrap();}}
    b.storage.save_block_output(&saved).await.unwrap();let events=b.storage.list_instance_events(&instance.tenant_id,instance.id,0,100).await.unwrap();assert_eq!(events.len(),1);assert_eq!(events[0].sequence,1,"rolled-back event consumes no sequence");
});

backend_test!(async fn concurrent_legacy_outputs_and_state_writer_share_parent_first_event_order(b) {
    let sequence=SequenceBuilder::new("concurrent-events").build();b.storage.create_sequence(&sequence).await.unwrap();let instance=InstanceBuilder::for_sequence(&sequence).build();b.storage.create_instance(&instance).await.unwrap();let one=output(instance.id);let two=output(instance.id);
    let results=tokio::time::timeout(std::time::Duration::from_secs(5),async {tokio::join!(b.storage.save_block_output(&one),b.storage.save_block_output(&two),b.storage.conditional_update_instance_state(instance.id,InstanceState::Scheduled,InstanceState::Paused,None))}).await.expect("parent-first output locks must not deadlock");results.0.unwrap();results.1.unwrap();assert!(results.2.unwrap());
    let events=b.storage.list_instance_events(&instance.tenant_id,instance.id,0,100).await.unwrap();assert_eq!(events.len(),3);assert_eq!(events.iter().map(|event|event.sequence).collect::<Vec<_>>(),vec![1,2,3]);
});

backend_test!(async fn output_removal_helpers_emit_events_and_invalidate_stale_snapshot_versions(b) {
    let sequence=SequenceBuilder::new("output-removal-events").build();b.storage.create_sequence(&sequence).await.unwrap();let instance=InstanceBuilder::for_sequence(&sequence).build();b.storage.create_instance(&instance).await.unwrap();
    let first=output(instance.id);let second=output(instance.id);let mut other=output(instance.id);other.block_id=BlockId::new("other");
    for row in [&first,&second,&other] {b.storage.save_block_output(row).await.unwrap();}
    let command=InstanceTx {instance_id:instance.id,tenant_id:instance.tenant_id.clone(),operation_id:Uuid::now_v7(),expect:TxExpectation::State(InstanceState::Scheduled),expected_updated_at:None,claim_token:None,changes:vec![InstanceChange::State {state:InstanceState::Paused,next_fire_at:None}],events:vec![(InstanceEventKind::StateChanged,json!({"to":"paused"}))]};let committed=b.storage.apply_instance_tx(&command).await.unwrap();
    b.storage.delete_block_output_by_id(first.id).await.unwrap();
    let mut stale=command.clone();stale.operation_id=Uuid::now_v7();stale.expect=TxExpectation::Version(committed.version);let mut context=instance.context.clone();context.data=json!({"must_not_apply":true});stale.changes=vec![InstanceChange::Context(context)];stale.events=vec![(InstanceEventKind::ContextChanged,json!({}))];assert!(b.storage.apply_instance_tx(&stale).await.is_err(),"output removal invalidates an aggregate Version expectation");
    assert_eq!(b.storage.delete_block_outputs(instance.id,&second.block_id).await.unwrap(),1);
    assert_eq!(b.storage.delete_block_outputs_batch(instance.id,std::slice::from_ref(&other.block_id)).await.unwrap(),1);
    let mut sentinel=output(instance.id);sentinel.output_ref=Some("__in_progress__".into());b.storage.save_block_output(&sentinel).await.unwrap();assert_eq!(b.storage.delete_sentinel_block_outputs(instance.id).await.unwrap(),1);
    let final_output=output(instance.id);b.storage.save_block_output(&final_output).await.unwrap();assert_eq!(b.storage.delete_all_block_outputs(instance.id).await.unwrap(),1);
    b.storage.delete_block_output_by_id(first.id).await.unwrap();
    let events=b.storage.list_instance_events(&instance.tenant_id,instance.id,0,100).await.unwrap();assert_eq!(events.iter().filter(|event|event.kind==InstanceEventKind::OutputRemoved).count(),5);assert!(events.iter().filter(|event|event.kind==InstanceEventKind::OutputRemoved).all(|event|event.payload["source"]=="storage_compat"));assert!(!serde_json::to_string(&events).unwrap().contains("secret-output-body"));
    assert_eq!(events.iter().map(|event|event.sequence).collect::<Vec<_>>(),(1..=events.len() as u64).collect::<Vec<_>>());
});

backend_test!(async fn claimed_compaction_and_deletion_keep_claim_fences_and_log_removal(b) {
    let sequence=SequenceBuilder::new("claimed-output-removal").build();b.storage.create_sequence(&sequence).await.unwrap();let instance=InstanceBuilder::for_sequence(&sequence).build();b.storage.create_instance(&instance).await.unwrap();let mut saved=Vec::new();for _ in 0..3 {let row=output(instance.id);b.storage.save_block_output(&row).await.unwrap();saved.push(row);}
    let claim=b.storage.claim_due_instances(Utc::now(),1,0).await.unwrap().pop().unwrap();let token=claim.claimed_at.unwrap();let baseline=b.storage.list_instance_events(&instance.tenant_id,instance.id,0,100).await.unwrap().len();
    assert_eq!(b.storage.compact_block_outputs(instance.id,&[&saved[0].block_id],1,Some(token)).await.unwrap(),Some(2));
    assert!(!b.storage.delete_block_output_by_id_claimed(instance.id,saved[2].id,token-chrono::Duration::seconds(1)).await.unwrap());assert!(b.storage.delete_block_output_by_id_claimed(instance.id,saved[2].id,token).await.unwrap());
    let events=b.storage.list_instance_events(&instance.tenant_id,instance.id,0,100).await.unwrap();assert_eq!(events.len(),baseline+3);assert!(events[baseline..].iter().all(|event|event.kind==InstanceEventKind::OutputRemoved));
});

backend_test!(async fn concurrent_legacy_delete_and_append_have_no_inverse_parent_child_lock(b) {
    let sequence=SequenceBuilder::new("delete-output-locks").build();b.storage.create_sequence(&sequence).await.unwrap();let instance=InstanceBuilder::for_sequence(&sequence).build();b.storage.create_instance(&instance).await.unwrap();let original=output(instance.id);b.storage.save_block_output(&original).await.unwrap();let additional=output(instance.id);
    let (removed,appended)=tokio::time::timeout(std::time::Duration::from_secs(5),async {tokio::join!(b.storage.delete_block_output_by_id(original.id),b.storage.save_block_output(&additional))}).await.expect("existing output deletion locks the parent before the child");removed.unwrap();appended.unwrap();
    let events=b.storage.list_instance_events(&instance.tenant_id,instance.id,0,100).await.unwrap();assert_eq!(events.len(),3);assert_eq!(events.iter().filter(|event|event.kind==InstanceEventKind::OutputRemoved).count(),1);
});

async fn reject_output_removal_events(raw: &RawPool) {
    match raw {
        RawPool::Sqlite(pool) => {
            sqlx::raw_sql("CREATE TRIGGER reject_removed_event BEFORE INSERT ON instance_events WHEN json_extract(NEW.record,'$.kind')='output_removed' BEGIN SELECT RAISE(ABORT,'injected removal event failure'); END;").execute(pool).await.unwrap();
        }
        #[cfg(feature = "postgres")]
        RawPool::Postgres(pool) => {
            sqlx::raw_sql("CREATE FUNCTION reject_removed_event() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.record->>'kind'='output_removed' THEN RAISE EXCEPTION 'injected removal event failure'; END IF;RETURN NEW;END $$;CREATE TRIGGER reject_removed_event BEFORE INSERT ON instance_events FOR EACH ROW EXECUTE FUNCTION reject_removed_event();").execute(pool).await.unwrap();
        }
    }
}

backend_test!(async fn aggregate_purge_and_sequence_delete_do_not_synthesize_output_removal_events(b) {
    let sequence = SequenceBuilder::new("purge-output-events").build();
    b.storage.create_sequence(&sequence).await.unwrap();
    // Retention erases the event stream. Reject spurious events at insertion
    // so a later cascade cannot hide them.
    reject_output_removal_events(&b.raw).await;
    for delete_sequence in [false, true] {
        let instance = InstanceBuilder::for_sequence(&sequence).state(InstanceState::Completed).build();
        b.storage.create_instance(&instance).await.unwrap();
        b.storage.save_block_output(&output(instance.id)).await.unwrap();
        let events = b.storage.list_instance_events(&instance.tenant_id, instance.id, 0, 100).await.unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].kind, InstanceEventKind::OutputSaved);
        if delete_sequence {
            b.storage.delete_sequence(sequence.id).await.unwrap();
        } else {
            assert_eq!(async { b.storage.resources()?.purge_terminal_instances(&[instance.id]).await }.await.unwrap(), 1);
        }
        assert!(b.storage.list_instance_events(&instance.tenant_id, instance.id, 0, 100).await.unwrap().is_empty());
    }
    let markers:i64=match &b.raw {RawPool::Sqlite(pool)=>sqlx::query_scalar("SELECT COUNT(*) FROM instance_tx_active").fetch_one(pool).await.unwrap(),#[cfg(feature="postgres")]RawPool::Postgres(pool)=>sqlx::query_scalar("SELECT COUNT(*) FROM instance_tx_active").fetch_one(pool).await.unwrap()};assert_eq!(markers,0,"GC suppression marker leaves with deleted aggregate");
});

backend_test!(async fn removal_event_failure_rolls_back_output_delete_and_leaves_no_sequence_gap(b) {
    let sequence=SequenceBuilder::new("remove-event-rollback").build();b.storage.create_sequence(&sequence).await.unwrap();let instance=InstanceBuilder::for_sequence(&sequence).build();b.storage.create_instance(&instance).await.unwrap();let saved=output(instance.id);b.storage.save_block_output(&saved).await.unwrap();
    reject_output_removal_events(&b.raw).await;
    assert!(b.storage.delete_block_output_by_id(saved.id).await.is_err());assert!(b.storage.get_block_output(instance.id,&saved.block_id).await.unwrap().is_some());assert_eq!(b.storage.list_instance_events(&instance.tenant_id,instance.id,0,100).await.unwrap().len(),1);
    match &b.raw {RawPool::Sqlite(pool)=>{sqlx::raw_sql("DROP TRIGGER reject_removed_event;").execute(pool).await.unwrap();},#[cfg(feature="postgres")]RawPool::Postgres(pool)=>{sqlx::raw_sql("DROP TRIGGER reject_removed_event ON instance_events;DROP FUNCTION reject_removed_event();").execute(pool).await.unwrap();}}
    b.storage.delete_block_output_by_id(saved.id).await.unwrap();let events=b.storage.list_instance_events(&instance.tenant_id,instance.id,0,100).await.unwrap();assert_eq!(events.len(),2);assert_eq!(events[1].sequence,2);assert_eq!(events[1].kind,InstanceEventKind::OutputRemoved);
});

backend_test!(async fn explicit_resume_removal_is_covered_once_by_its_command_event(b) {
    let sequence=SequenceBuilder::new("resume-removal-events").build();b.storage.create_sequence(&sequence).await.unwrap();let instance=InstanceBuilder::for_sequence(&sequence).state(InstanceState::Paused).build();b.storage.create_instance(&instance).await.unwrap();let saved=output(instance.id);b.storage.save_block_output(&saved).await.unwrap();let snapshot=b.storage.get_instance(instance.id).await.unwrap().unwrap();
    let result=b.storage.apply_instance_tx(&InstanceTx {instance_id:instance.id,tenant_id:instance.tenant_id.clone(),operation_id:Uuid::now_v7(),expect:TxExpectation::State(InstanceState::Paused),expected_updated_at:Some(snapshot.updated_at),claim_token:None,changes:vec![InstanceChange::Resume {blocks:vec![saved.block_id],context:snapshot.context,signals:vec![]}],events:vec![(InstanceEventKind::Resumed,json!({}))]}).await.unwrap();assert_eq!(result.outputs_deleted,1);
    let events=b.storage.list_instance_events(&instance.tenant_id,instance.id,0,100).await.unwrap();assert_eq!(events.len(),2);assert_eq!(events[1].kind,InstanceEventKind::Resumed);assert!(!events.iter().any(|event|event.kind==InstanceEventKind::OutputRemoved));
});
