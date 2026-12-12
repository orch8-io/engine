use chrono::Utc;
use orch8_storage::testing::fixtures::{InstanceBuilder, SequenceBuilder};
use orch8_storage::{backend_test, testing::backends::RawPool};
use orch8_types::instance::InstanceState;
use orch8_types::instance_tx::{InstanceChange, InstanceEventKind, InstanceTx, TxExpectation};
use serde_json::json;
use uuid::Uuid;

// SQLite's immediate write reservation already serializes the two writers.
#[cfg(feature = "postgres")]
backend_test!(async fn postgres_resume_supersession_preserves_a_concurrent_child_metadata_edit(b) {
    if !b.kind.is_postgres() { return; }
    let sequence=SequenceBuilder::new("child-metadata-race").step("step","noop").build();
    b.storage.create_sequence(&sequence).await.unwrap();
    let parent=InstanceBuilder::for_sequence(&sequence).state(InstanceState::Paused).build();
    let child=InstanceBuilder::for_sequence(&sequence).parent(parent.id).metadata(json!({"_parent_block_id":"step"})).build();
    b.storage.create_instance(&parent).await.unwrap();
    b.storage.create_instance(&child).await.unwrap();
    let parent = b.storage.get_instance(parent.id).await.unwrap().unwrap();
    let mut editor=b.pg_pool().begin().await.unwrap();
    sqlx::query("SELECT id FROM task_instances WHERE id=$1 FOR UPDATE").bind(child.id.into_uuid()).fetch_one(&mut *editor).await.unwrap();
    let xid: i64=sqlx::query_scalar("SELECT txid_current()::bigint").fetch_one(&mut *editor).await.unwrap();
    let storage=b.storage.clone();
    let command=InstanceTx{
        instance_id:parent.id,tenant_id:parent.tenant_id.clone(),operation_id:Uuid::now_v7(),expect:TxExpectation::State(parent.state),expected_updated_at:Some(parent.updated_at),claim_token:None,
        changes:vec![InstanceChange::Resume{blocks:vec![orch8_types::ids::BlockId::new("step")],context:parent.context,signals:vec![]}],
        events:vec![(InstanceEventKind::Resumed,json!({}))],
    };
    let resume=tokio::spawn(async move { storage.apply_instance_tx(&command).await });
    tokio::time::timeout(std::time::Duration::from_secs(10),async {
        loop {
            let waiting:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_locks WHERE locktype='transactionid' AND transactionid::text=$1 AND NOT granted)")
                .bind(xid.to_string()).fetch_one(b.pg_pool()).await.unwrap();
            if waiting { break; }
            tokio::task::yield_now().await;
        }
    }).await.expect("resume must wait for the held child row");
    sqlx::query("UPDATE task_instances SET metadata=metadata || '{\"concurrent\":true}'::jsonb WHERE id=$1")
        .bind(child.id.into_uuid()).execute(&mut *editor).await.unwrap();
    editor.commit().await.unwrap();
    resume.await.unwrap().unwrap();
    let stored=b.storage.get_instance(child.id).await.unwrap().unwrap();
    assert_eq!(stored.metadata["concurrent"],true);
    assert_eq!(stored.metadata["_superseded"],true);
});

backend_test!(async fn transaction_audit_and_webhook_payloads_are_sealed_and_deliverable(b) {
    let sequence=SequenceBuilder::new("sealed-tx").step("step","noop").build();
    b.storage.create_sequence(&sequence).await.unwrap();
    let instance=InstanceBuilder::for_sequence(&sequence).build();
    b.storage.create_instance(&instance).await.unwrap();
    let secret=json!({"secret":"private-audit-and-webhook-test"});
    let audit=orch8_types::audit::AuditLogEntry{
        id:Uuid::now_v7(),instance_id:instance.id,tenant_id:instance.tenant_id.clone(),event_type:"state_transition".into(),
        from_state:Some("scheduled".into()),to_state:Some("paused".into()),block_id:None,details:secret.clone(),created_at:Utc::now(),
    };
    let webhook=orch8_types::webhook_outbox::WebhookOutboxEntry{
        id:Uuid::now_v7(),url:"https://example.invalid/hooks".into(),event_type:"instance.paused".into(),instance_id:Some(instance.id.into_uuid()),
        payload:secret.clone(),attempts:0,last_error:None,created_at:Utc::now(),delivery_id:None,
        status:orch8_types::webhook_outbox::WebhookOutboxStatus::Pending,next_attempt_at:None,claimed_at:None,
    };
    b.storage.apply_instance_tx(&InstanceTx {
        instance_id:instance.id,tenant_id:instance.tenant_id.clone(),operation_id:Uuid::now_v7(),expect:TxExpectation::State(instance.state),expected_updated_at:None,claim_token:None,
        changes:vec![InstanceChange::State{state:InstanceState::Paused,next_fire_at:None},InstanceChange::Audit(audit),InstanceChange::Webhooks(vec![webhook.clone()])],
        events:vec![(InstanceEventKind::StateChanged,json!({}))],
    }).await.unwrap();
    assert_eq!(b.storage.list_audit_log(instance.id,100).await.unwrap()[0].details,secret);
    assert_eq!(b.storage.list_tenant_changes(&instance.tenant_id,None,100).await.unwrap()[0].details,secret);
    assert_eq!(b.storage.get_webhook_outbox(webhook.id).await.unwrap().unwrap().payload,secret);
    let raw: (String,String) = match &b.raw {
        #[cfg(feature = "postgres")]
        RawPool::Postgres(pool) => sqlx::query_as("SELECT (SELECT details::text FROM audit_log LIMIT 1),(SELECT payload::text FROM webhook_outbox LIMIT 1)").fetch_one(pool).await.unwrap(),
        RawPool::Sqlite(pool) => sqlx::query_as("SELECT (SELECT details FROM audit_log LIMIT 1),(SELECT payload FROM webhook_outbox LIMIT 1)").fetch_one(pool).await.unwrap(),
    };
    assert_eq!(raw.0.contains("private-audit-and-webhook-test"),!b.kind.is_encrypted());
    assert_eq!(raw.1.contains("private-audit-and-webhook-test"),!b.kind.is_encrypted());
    let claimed=b.storage.claim_due_webhook_outbox(Utc::now(),10).await.unwrap();
    assert_eq!(claimed[0].payload,secret);
});

backend_test!(async fn unclaimed_operator_stops_cannot_smuggle_other_running_writes(b) {
    for stop in [InstanceState::Cancelled, InstanceState::Paused] {
    let sequence = SequenceBuilder::new("claim-race").step("step", "noop").build();
    b.storage.create_sequence(&sequence).await.unwrap();
    let instance = InstanceBuilder::for_sequence(&sequence).due_now().build();
    b.storage.create_instance(&instance).await.unwrap();
    let running = b.storage.claim_due_instances(Utc::now(),1,0).await.unwrap().pop().unwrap();
    let baseline_events = b.storage.list_instance_events(&instance.tenant_id,instance.id,0,100).await.unwrap().len();
    let mut command = InstanceTx { instance_id:instance.id,tenant_id:instance.tenant_id.clone(),operation_id:Uuid::now_v7(),
        expect:TxExpectation::State(InstanceState::Running),expected_updated_at:Some(running.updated_at),claim_token:None,
        changes:vec![InstanceChange::State{state:stop,next_fire_at:None},InstanceChange::State{state:InstanceState::Scheduled,next_fire_at:None}],
        events:vec![(InstanceEventKind::StateChanged,json!({}))] };
    assert!(b.storage.apply_instance_tx(&command).await.is_err());
    command.changes.pop();
    command.changes.push(InstanceChange::Context(running.context.clone()));
    assert!(b.storage.apply_instance_tx(&command).await.is_err());
    assert_eq!(b.storage.get_instance(instance.id).await.unwrap().unwrap().state,InstanceState::Running);
    assert_eq!(b.storage.list_instance_events(&instance.tenant_id,instance.id,0,100).await.unwrap().len(),baseline_events);
    command.changes.pop();
    assert!(b.storage.apply_instance_tx(&command).await.is_err());
    command.changes.push(InstanceChange::Audit(orch8_types::audit::AuditLogEntry {
        id: Uuid::now_v7(),
        tenant_id: instance.tenant_id.clone(),
        instance_id: instance.id,
        event_type: "state_transition".into(),
        from_state: Some("running".into()),
        to_state: Some(stop.to_string()),
        block_id: None,
        details: serde_json::Value::Null,
        created_at: Utc::now(),
    }));
    b.storage.apply_instance_tx(&command).await.unwrap();
    assert_eq!(b.storage.get_instance(instance.id).await.unwrap().unwrap().state,stop);
    }
});

backend_test!(async fn resume_then_merge_preserves_new_run_and_context_on_every_backend(b) {
    let sequence = SequenceBuilder::new("merge-resume").step("step", "noop").build();
    b.storage.create_sequence(&sequence).await.unwrap();
    let mut instance = InstanceBuilder::for_sequence(&sequence).state(InstanceState::Paused).build();
    instance.context.runtime.run_id=Some("old-run".into());
    instance.context.runtime.total_steps_executed=5;
    instance.context.data=json!({"old":true});
    b.storage.create_instance(&instance).await.unwrap();
    let instance = b.storage.get_instance(instance.id).await.unwrap().unwrap();
    let mut context=instance.context.clone();
    context.runtime.run_id=Some("new-run".into());
    context.runtime.total_steps_executed=0;
    context.data=json!({"new":true});
    b.storage.apply_instance_tx(&InstanceTx {
        instance_id:instance.id,tenant_id:instance.tenant_id.clone(),operation_id:Uuid::now_v7(),expect:TxExpectation::State(InstanceState::Paused),
        expected_updated_at:Some(instance.updated_at),claim_token:None,
        changes:vec![InstanceChange::Resume{blocks:vec![],context,signals:vec![]},InstanceChange::MergeContextData{key:"answer".into(),value:json!(42)}],
        events:vec![(InstanceEventKind::Resumed,json!({}))],
    }).await.unwrap();
    let stored=b.storage.get_instance(instance.id).await.unwrap().unwrap();
    assert_eq!(stored.context.runtime.run_id.as_deref(),Some("new-run"));
    assert_eq!(stored.context.runtime.total_steps_executed,0);
    assert_eq!(stored.context.data,json!({"new":true,"answer":42}));
});

backend_test!(async fn deadline_projection_advances_version_once_per_commit(b) {
    let sequence=SequenceBuilder::new("deadline-version").step("step","noop").build();
    b.storage.create_sequence(&sequence).await.unwrap();
    let instance=InstanceBuilder::for_sequence(&sequence).state(InstanceState::Waiting).build();
    b.storage.create_instance(&instance).await.unwrap();
    let command=InstanceTx {
        instance_id:instance.id,tenant_id:instance.tenant_id.clone(),operation_id:Uuid::now_v7(),expect:TxExpectation::Version(0),expected_updated_at:None,claim_token:None,
        changes:vec![InstanceChange::Deadlines(vec![orch8_types::deadline::DeadlineRegistration{
            activation_id:"step-one".into(),run_id:None,block_id:orch8_types::ids::BlockId::new("step"),node_id:None,
            kind:orch8_types::deadline::DeadlineKind::Sla,due_at:Utc::now()+chrono::Duration::seconds(30),
        }])],events:vec![(InstanceEventKind::StateChanged,json!({}))],
    };
    let first=b.storage.apply_instance_tx(&command).await.unwrap();
    assert_eq!(first.version,1);
    let mut clear=command;
    clear.operation_id=Uuid::now_v7();clear.expect=TxExpectation::Version(1);
    clear.changes.insert(0,InstanceChange::State{state:InstanceState::Scheduled,next_fire_at:None});
    let second=b.storage.apply_instance_tx(&clear).await.unwrap();
    assert_eq!(second.version,2);
});

backend_test!(async fn cancelled_resume_keeps_outputs_and_context_and_concurrent_resume_has_one_winner(b) {
    let sequence = SequenceBuilder::new("resume-race").step("step", "noop").build();
    b.storage.create_sequence(&sequence).await.unwrap();
    let instance = InstanceBuilder::for_sequence(&sequence).state(InstanceState::Paused).build();
    b.storage.create_instance(&instance).await.unwrap();
    let output = orch8_types::output::BlockOutput {
        id: Uuid::now_v7(), instance_id: instance.id, block_id: orch8_types::ids::BlockId::new("step"),
        output: json!({"evidence":"keep"}), output_ref: None, output_size: 19, attempt: 0, created_at: Utc::now(),
    };
    b.storage.save_block_output(&output).await.unwrap();
    let instance = b.storage.get_instance(instance.id).await.unwrap().unwrap();
    let command = InstanceTx {
        instance_id: instance.id, tenant_id: instance.tenant_id.clone(), operation_id: Uuid::now_v7(),
        expect: TxExpectation::State(InstanceState::Paused), expected_updated_at: Some(instance.updated_at), claim_token: None,
        changes: vec![InstanceChange::Resume { blocks: vec![output.block_id.clone()], context: instance.context.clone(), signals: vec![] }],
        events: vec![(InstanceEventKind::Resumed, json!({}))],
    };
    assert!(b.storage.conditional_update_instance_state(instance.id, InstanceState::Paused, InstanceState::Cancelled, None).await.unwrap());
    assert!(b.storage.apply_instance_tx(&command).await.is_err());
    let evidence = b.storage.get_block_output(instance.id,&output.block_id).await.unwrap().unwrap();
    assert_eq!(evidence.output, output.output);
    assert_eq!(b.storage.get_instance(instance.id).await.unwrap().unwrap().state,InstanceState::Cancelled);
    let fresh = b.storage.get_instance(instance.id).await.unwrap().unwrap();
    let baseline_events = b.storage.list_instance_events(&instance.tenant_id,instance.id,0,100).await.unwrap().len();
    let mut a = command;
    a.expect = TxExpectation::State(InstanceState::Cancelled);
    a.expected_updated_at = Some(fresh.updated_at);
    let mut other = a.clone();
    other.operation_id = Uuid::now_v7();
    let (one,two) = tokio::join!(b.storage.apply_instance_tx(&a),b.storage.apply_instance_tx(&other));
    assert_eq!(usize::from(one.is_ok())+usize::from(two.is_ok()),1);
    assert!(b.storage.get_block_output(instance.id,&output.block_id).await.unwrap().is_none());
    assert_eq!(b.storage.list_instance_events(&instance.tenant_id,instance.id,0,100).await.unwrap().len(),baseline_events+1);
});

backend_test!(async fn version_expectation_observes_legacy_snapshot_writes(b) {
    let sequence = SequenceBuilder::new("version-race").step("step", "noop").build();
    b.storage.create_sequence(&sequence).await.unwrap();
    let instance = InstanceBuilder::for_sequence(&sequence).build();
    b.storage.create_instance(&instance).await.unwrap();
    let mut context = instance.context.clone();
    context.data = json!({"concurrent":true});
    b.storage.update_instance_context(instance.id,&context).await.unwrap();
    let command = InstanceTx {
        instance_id:instance.id, tenant_id:instance.tenant_id.clone(), operation_id:Uuid::now_v7(),
        expect:TxExpectation::Version(0),expected_updated_at:None,claim_token:None,
        changes:vec![InstanceChange::Context(instance.context)],events:vec![(InstanceEventKind::OutputSaved,json!({}))],
    };
    assert!(b.storage.apply_instance_tx(&command).await.is_err());
    assert_eq!(b.storage.get_instance(instance.id).await.unwrap().unwrap().context.data,context.data);
});

backend_test!(async fn instance_tx_is_atomic_replayable_and_scoped(b) {
    let sequence = SequenceBuilder::new("tx-tenant").step("step", "noop").build();
    b.storage.create_sequence(&sequence).await.unwrap();
    let mut instance = InstanceBuilder::for_sequence(&sequence).build();
    instance.updated_at = chrono::DateTime::from_timestamp(1_800_000_000, 123_456_789).unwrap();
    b.storage.create_instance(&instance).await.unwrap();
    // Match the stored timestamp precision when constructing an exact guard.
    let instance = b.storage.get_instance(instance.id).await.unwrap().unwrap();
    let command = InstanceTx {
        instance_id: instance.id,
        tenant_id: instance.tenant_id.clone(),
        operation_id: Uuid::now_v7(),
        expect: TxExpectation::State(instance.state),
        expected_updated_at: Some(instance.updated_at),
        claim_token: None,
        changes: vec![InstanceChange::State { state: InstanceState::Cancelled, next_fire_at: None }],
        events: vec![(InstanceEventKind::StateChanged, json!({"reason":"test-secret"}))],
    };
    let first = b.storage.apply_instance_tx(&command).await.unwrap();
    assert_eq!(first.version, 1);
    assert!(!first.replayed);
    let second = b.storage.apply_instance_tx(&command).await.unwrap();
    assert!(second.replayed);
    assert_eq!(first.version, second.version);
    let events = b.storage.list_instance_events(&instance.tenant_id, instance.id, 0, 100).await.unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].sequence, 1);
    assert_eq!(events[0].payload, json!({"reason":"test-secret"}));
    let raw: String = match &b.raw {
        #[cfg(feature = "postgres")]
        RawPool::Postgres(pool) => sqlx::query_scalar("SELECT record::text FROM instance_events LIMIT 1").fetch_one(pool).await.unwrap(),
        RawPool::Sqlite(pool) => sqlx::query_scalar("SELECT record FROM instance_events LIMIT 1").fetch_one(pool).await.unwrap(),
    };
    assert_eq!(raw.contains("test-secret"), !b.kind.is_encrypted());
    let mut conflict = command.clone();
    conflict.events[0].1 = json!({"reason":"different"});
    assert!(b.storage.apply_instance_tx(&conflict).await.is_err());
    let mut stale = command.clone();
    stale.operation_id = Uuid::now_v7();
    assert!(b.storage.apply_instance_tx(&stale).await.is_err());
    assert_eq!(b.storage.list_instance_events(&instance.tenant_id, instance.id, 0, 100).await.unwrap().len(), 1);
    let mut foreign = command;
    foreign.tenant_id = orch8_types::ids::TenantId::new("other").unwrap();
    assert!(b.storage.apply_instance_tx(&foreign).await.is_err());
    assert!(b.storage.list_instance_events(&foreign.tenant_id, instance.id, 0, 100).await.unwrap().is_empty());
    assert_eq!(b.storage.get_instance(instance.id).await.unwrap().unwrap().state, InstanceState::Cancelled);
});

backend_test!(async fn instance_tx_rolls_back_outputs_when_a_later_write_fails(b) {
    let sequence = SequenceBuilder::new("tx-rollback").step("step", "noop").build();
    b.storage.create_sequence(&sequence).await.unwrap();
    let instance = InstanceBuilder::for_sequence(&sequence).build();
    b.storage.create_instance(&instance).await.unwrap();
    let output = orch8_types::output::BlockOutput {
        id: Uuid::now_v7(), instance_id: instance.id,
        block_id: orch8_types::ids::BlockId::new("step"), output: json!({"secret":42}),
        output_ref: None, output_size: 13, attempt: 0, created_at: Utc::now(),
    };
    let command = InstanceTx {
        instance_id: instance.id, tenant_id: instance.tenant_id.clone(), operation_id: Uuid::now_v7(),
        expect: TxExpectation::State(instance.state), expected_updated_at: None, claim_token: None,
        changes: vec![InstanceChange::Output(output.clone()), InstanceChange::Output(output)],
        events: vec![(InstanceEventKind::OutputSaved, json!({}))],
    };
    assert!(b.storage.apply_instance_tx(&command).await.is_err());
    assert!(b.storage.get_block_output(instance.id, &orch8_types::ids::BlockId::new("step")).await.unwrap().is_none());
    assert!(b.storage.list_instance_events(&instance.tenant_id, instance.id, 0, 100).await.unwrap().is_empty());
});

backend_test!(async fn failed_run_retry_keeps_outputs_and_rolls_back_if_its_event_fails(b) {
    use orch8_storage::lifecycle::{RetryOutcome, retry_failed_instance};
    use orch8_types::{ids::BlockId, output::BlockOutput};

    let sequence = SequenceBuilder::new("retry-atomic").step("complete", "noop").step("failed", "noop").build();
    b.storage.create_sequence(&sequence).await.unwrap();
    let mut instance = InstanceBuilder::for_sequence(&sequence).state(InstanceState::Failed).build();
    instance.context.runtime.run_id = Some("original-run".into());
    instance.context.runtime.total_steps_executed = 2;
    instance.context.data = json!({"value": "retained"});
    b.storage.create_instance(&instance).await.unwrap();
    let completed = BlockId::new("complete");
    let failed = BlockId::new("failed");
    for (block_id, output_ref) in [(&completed, None), (&failed, Some("__error__".into()))] {
        b.storage.save_block_output(&BlockOutput {
            id: Uuid::now_v7(), instance_id: instance.id, block_id: block_id.clone(),
            output: json!({"ok": true}), output_ref, output_size: 11,
            attempt: 1, created_at: Utc::now(),
        }).await.unwrap();
    }

    match &b.raw {
        RawPool::Sqlite(pool) => {
            sqlx::raw_sql("CREATE TRIGGER reject_retry_event BEFORE INSERT ON instance_events
                BEGIN SELECT RAISE(ABORT, 'retry event injection'); END;")
                .execute(pool).await.unwrap();
        }
        #[cfg(feature = "postgres")]
        RawPool::Postgres(pool) => {
            sqlx::raw_sql("CREATE FUNCTION reject_retry_event() RETURNS trigger AS
                $$ BEGIN RAISE EXCEPTION 'retry event injection'; END; $$ LANGUAGE plpgsql;
                CREATE TRIGGER reject_retry_event BEFORE INSERT ON instance_events
                FOR EACH ROW EXECUTE FUNCTION reject_retry_event();")
                .execute(pool).await.unwrap();
        }
    }
    assert!(retry_failed_instance(b.storage.as_ref(), instance.id).await.is_err());
    let stored = b.storage.get_instance(instance.id).await.unwrap().unwrap();
    assert_eq!(stored.state, InstanceState::Failed);
    assert_eq!(stored.context.runtime.run_id.as_deref(), Some("original-run"));
    assert!(b.storage.get_block_output(instance.id, &failed).await.unwrap().is_some());

    match &b.raw {
        RawPool::Sqlite(pool) => {
            sqlx::query("DROP TRIGGER reject_retry_event").execute(pool).await.unwrap();
        }
        #[cfg(feature = "postgres")]
        RawPool::Postgres(pool) => {
            sqlx::query("DROP TRIGGER reject_retry_event ON instance_events").execute(pool).await.unwrap();
        }
    }
    let (first, second) = tokio::join!(
        retry_failed_instance(b.storage.as_ref(), instance.id),
        retry_failed_instance(b.storage.as_ref(), instance.id),
    );
    assert_eq!([first.unwrap(), second.unwrap()].into_iter().filter(|outcome| *outcome == RetryOutcome::Retried).count(), 1);
    let stored = b.storage.get_instance(instance.id).await.unwrap().unwrap();
    assert_eq!(stored.state, InstanceState::Scheduled);
    assert_ne!(stored.context.runtime.run_id.as_deref(), Some("original-run"));
    assert_eq!(stored.context.runtime.total_steps_executed, 0);
    assert_eq!(stored.context.data, instance.context.data);
    assert!(b.storage.get_block_output(instance.id, &failed).await.unwrap().is_none());
    assert!(b.storage.get_block_output(instance.id, &completed).await.unwrap().is_some());
    let events = b.storage.list_instance_events(&instance.tenant_id, instance.id, 0, 100).await.unwrap();
    assert_eq!(events.iter().filter(|event| event.kind == InstanceEventKind::Resumed).count(), 1);
});
