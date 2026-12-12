use super::*;
use chrono::Utc;
use orch8_storage::testing::fixtures::{
    InstanceBuilder, SequenceBuilder, StepBuilder, WorkerTaskBuilder,
};
use orch8_storage::worker_admission::{WorkerDispatchIntent, WorkerDispatchPublication};
use orch8_storage::worker_claim::{WorkerClaimPrincipal, WorkerClaimRequest};
use orch8_storage::worker_invocation::WorkerDispatchSelection;
use orch8_types::instance::InstanceState;
use serde_json::json;

async fn fixture(
    storage: &dyn StorageBackend,
    browser: bool,
) -> (TaskInstance, WorkerTask, WorkerClaim) {
    fixture_mode(storage, browser, true).await
}

async fn fixture_mode(
    storage: &dyn StorageBackend,
    browser: bool,
    admitted: bool,
) -> (TaskInstance, WorkerTask, WorkerClaim) {
    let step = StepBuilder::new("work", "external").build();
    let seq = SequenceBuilder::new("worker-command")
        .step_def(step.clone())
        .build();
    storage.create_sequence(&seq).await.unwrap();
    let mut instance = InstanceBuilder::for_sequence(&seq).due_now().build();
    instance.context.runtime.run_id = Some(Uuid::now_v7().to_string());
    instance.context.runtime.current_step = Some(step.id.clone());
    instance.context.runtime.current_step_started_at = Some(Utc::now());
    storage.create_instance(&instance).await.unwrap();
    let instance = storage
        .claim_due_instances(Utc::now() + chrono::Duration::seconds(1), 1, 0)
        .await
        .unwrap()
        .pop()
        .unwrap();
    let task = WorkerTaskBuilder::for_step(&instance, &step)
        .attempt(0)
        .created_at(Utc::now())
        .build();
    if admitted {
        let fence = storage
            .prepare_worker_dispatch(
                &instance,
                &step.id,
                &WorkerDispatchSelection::Flat {
                    step_started_at: instance.context.runtime.current_step_started_at.unwrap(),
                },
            )
            .await
            .unwrap()
            .unwrap();
        let effect = fixture_effect(&task, &fence);
        assert!(matches!(
            storage
                .admit_worker_dispatch(
                    &WorkerDispatchIntent::new(task.clone(), fence, Some(effect)).unwrap()
                )
                .await
                .unwrap(),
            WorkerDispatchPublication::Published { .. }
        ));
    } else {
        storage.create_worker_task(&task).await.unwrap();
    }
    assert!(
        storage
            .conditional_update_instance_state(
                instance.id,
                InstanceState::Running,
                InstanceState::Waiting,
                None
            )
            .await
            .unwrap()
    );
    let capabilities = Some(serde_json::from_value(json!({
        "runtime_id": orch8_types::continuity::RuntimeId::new(), "kind": if browser { "browser" } else { "server" }, "trust": "registered",
        "handlers": ["external"], "observed_at": Utc::now(), "expires_at": Utc::now() + chrono::Duration::hours(1),
    })).unwrap());
    let request = WorkerClaimRequest::new(
        WorkerClaimPrincipal::Root {},
        "external".into(),
        "worker".into(),
        Some(instance.tenant_id.clone()),
        None,
        capabilities,
        1,
    )
    .unwrap();
    let task = storage
        .claim_worker_tasks_with_authority(&request)
        .await
        .unwrap()
        .pop()
        .unwrap();
    let claim = WorkerClaim::new(task.worker_id.clone().unwrap(), task.claim_epoch);
    let instance = storage.get_instance(instance.id).await.unwrap().unwrap();
    (instance, task, claim)
}

fn fixture_effect(
    task: &WorkerTask,
    fence: &orch8_storage::worker_invocation::WorkerDispatchFence,
) -> orch8_storage::worker_admission::WorkerEffectPlan {
    use orch8_storage::worker_admission::{WorkerEffectPlan, dispatch_effect, dispatch_scope};
    use orch8_types::continuity::{EffectId, EffectReceipt, EffectState, ExecutionEpoch};
    let scope = dispatch_scope(fence);
    let proof = dispatch_effect(task, EffectId::new());
    let now = Utc::now();
    WorkerEffectPlan::new(
        EffectReceipt {
            id: proof.effect_id,
            tenant_id: fence.tenant_id.clone(),
            continuity_id: scope.continuity_id,
            epoch: ExecutionEpoch::from_u64(scope.epoch),
            instance_id: task.instance_id,
            block_id: task.block_id.clone(),
            kind: proof.kind,
            state: EffectState::Planned,
            destination_fingerprint: proof.destination_fingerprint,
            idempotency_key: None,
            request_sha256: proof.request_sha256,
            provider_receipt_id: None,
            attempt: u32::from(task.attempt),
            created_at: now,
            updated_at: now,
        },
        false,
    )
}

fn report<'a>(
    instance: &'a TaskInstance,
    task: &WorkerTask,
    claim: &'a WorkerClaim,
) -> WorkerReport<'a> {
    WorkerReport {
        tenant: Some(&instance.tenant_id),
        task_id: task.id,
        claim,
    }
}

orch8_storage::backend_test!(async fn completion_replay_uses_accepted_output_and_does_not_duplicate_logs(b) {
    let (instance, task, claim) = fixture(b.storage.as_ref(), false).await;
    let services = WorkerCompletionServices::new(b.storage.as_ref());
    let logs = vec![StepLogEntry { ts: Utc::now(), level: "info".into(), message: "once".into() }];
    let command = CompleteCommand { report: report(&instance, &task, &claim), output: Ok(json!({"original": true})), logs: &logs, bound_browser: false, traceparent: None };
    assert_eq!(complete(&services, command).await.unwrap(), WorkerReportOutcome::Accepted);
    let command = CompleteCommand { report: report(&instance, &task, &claim), output: Err("invalid resent JSON".into()), logs: &logs, bound_browser: false, traceparent: None };
    assert_eq!(complete(&services, command).await.unwrap(), WorkerReportOutcome::Replayed);
    let receipt = b.storage.get_worker_accepted_outcome(Some(&instance.tenant_id), task.id, &claim).await.unwrap().unwrap();
    assert_eq!(receipt.output, json!({"original": true}));
    assert_eq!(b.storage.list_step_logs(instance.id).await.unwrap().len(), 1);
    assert_eq!(b.storage.list_audit_log(instance.id, 100).await.unwrap().iter().filter(|entry| entry.event_type == crate::provenance::WORKER_OUTPUT_PROVENANCE_EVENT).count(), 1);
    let foreign = TenantId::unchecked("foreign");
    let command = CompleteCommand { report: WorkerReport { tenant: Some(&foreign), task_id: task.id, claim: &claim }, output: Ok(json!({})), logs: &[], bound_browser: false, traceparent: None };
    assert!(matches!(complete(&services, command).await, Err(WorkerCommandError::NotFound(_))));
} );

orch8_storage::backend_test!(async fn browser_and_context_admission_leave_the_task_unaccepted(b) {
    let (instance, task, claim) = fixture(b.storage.as_ref(), true).await;
    let mut services = WorkerCompletionServices::new(b.storage.as_ref());
    services.browser_output_max_bytes = 2;
    let command = CompleteCommand { report: report(&instance, &task, &claim), output: Ok(json!({"too": "large"})), logs: &[], bound_browser: false, traceparent: None };
    assert!(matches!(complete(&services, command).await, Err(WorkerCommandError::BrowserOutputTooLarge { .. })));
    services.browser_output_max_bytes = usize::MAX;
    services.max_context_bytes = 1;
    let command = CompleteCommand { report: report(&instance, &task, &claim), output: Ok(json!({"ok": true})), logs: &[], bound_browser: false, traceparent: None };
    assert!(matches!(complete(&services, command).await, Err(WorkerCommandError::ContextTooLarge(_))));
    assert!(b.storage.get_worker_accepted_outcome(Some(&instance.tenant_id), task.id, &claim).await.unwrap().is_none());
    assert_eq!(b.storage.get_worker_task(task.id).await.unwrap().unwrap().state, WorkerTaskState::Claimed);
} );

orch8_storage::backend_test!(async fn failed_report_replay_and_invalid_codes_do_not_repeat_logs(b) {
    let (instance, task, claim) = fixture(b.storage.as_ref(), false).await;
    let breakers = CircuitBreakerRegistry::new(10, 60);
    let mut services = WorkerCompletionServices::new(b.storage.as_ref());
    services.circuit_breakers = Some(&breakers);
    let command = FailCommand { report: report(&instance, &task, &claim), message: "failure", retryable: false, error_code: Some("bad\ncode"), logs: &[] };
    assert!(matches!(fail(&services, command).await, Err(WorkerCommandError::InvalidArgument(_))));
    let logs = vec![StepLogEntry { ts: Utc::now(), level: "error".into(), message: "once".into() }];
    let command = || FailCommand { report: report(&instance, &task, &claim), message: "failure", retryable: true, error_code: Some("Permanent"), logs: &logs };
    assert_eq!(fail(&services, command()).await.unwrap(), WorkerReportOutcome::Accepted);
    assert_eq!(fail(&services, command()).await.unwrap(), WorkerReportOutcome::Replayed);
    assert_eq!(breakers.get(&instance.tenant_id, "external").unwrap().failure_count, 1);
    assert_eq!(b.storage.list_step_logs(instance.id).await.unwrap().len(), 1);
} );

orch8_storage::backend_test!(async fn complete_race_has_one_acceptance_and_one_report_side_effect(b) {
    let (instance, task, claim) = fixture(b.storage.as_ref(), false).await;
    let services = WorkerCompletionServices::new(b.storage.as_ref());
    let logs = vec![StepLogEntry { ts: Utc::now(), level: "info".into(), message: "winner".into() }];
    let command = |output| CompleteCommand { report: report(&instance, &task, &claim), output: Ok(output), logs: &logs, bound_browser: false, traceparent: None };
    let (first, second) = tokio::join!(complete(&services, command(json!({"winner": 1}))), complete(&services, command(json!({"winner": 2}))));
    assert_eq!([&first, &second].into_iter().filter(|outcome| matches!(outcome, Ok(WorkerReportOutcome::Accepted))).count(), 1);
    for outcome in [first, second] {
        assert!(matches!(outcome, Ok(_) | Err(WorkerCommandError::LeaseChanged)));
    }
    assert_eq!(b.storage.list_step_logs(instance.id).await.unwrap().len(), 1);
    assert_eq!(b.storage.list_audit_log(instance.id, 100).await.unwrap().iter().filter(|entry| entry.event_type == crate::provenance::WORKER_OUTPUT_PROVENANCE_EVENT).count(), 1);
} );

orch8_storage::backend_test!(async fn wrong_claim_cannot_mutate_and_late_completion_cannot_resurrect_cancelled_instance(b) {
    let (instance, task, claim) = fixture(b.storage.as_ref(), false).await;
    let services = WorkerCompletionServices::new(b.storage.as_ref());
    let wrong = WorkerClaim::new(claim.worker_id.clone(), claim.claim_epoch + 1);
    let command = CompleteCommand { report: report(&instance, &task, &wrong), output: Ok(json!({})), logs: &[], bound_browser: false, traceparent: None };
    assert!(matches!(complete(&services, command).await, Err(WorkerCommandError::LeaseChanged)));
    assert_eq!(b.storage.get_worker_task(task.id).await.unwrap().unwrap().state, WorkerTaskState::Claimed);
    assert!(b.storage.conditional_update_instance_state(instance.id, InstanceState::Waiting, InstanceState::Cancelled, None).await.unwrap());
    let command = CompleteCommand { report: report(&instance, &task, &claim), output: Ok(json!({"late":true})), logs: &[], bound_browser: false, traceparent: None };
    complete(&services, command).await.unwrap();
    assert_eq!(b.storage.get_instance(instance.id).await.unwrap().unwrap().state, InstanceState::Cancelled);
} );

async fn report_fault(
    b: &orch8_storage::testing::backends::TestBackend,
    table: &str,
    install: bool,
) {
    use orch8_storage::testing::backends::RawPool;
    assert!(["worker_report_intents", "audit_log"].contains(&table));
    let sql = match (&b.raw, install) {
        (RawPool::Sqlite(_), true) => format!(
            "CREATE TRIGGER reject_worker_report BEFORE INSERT ON {table} BEGIN SELECT RAISE(ABORT,'injected report write failure'); END;"
        ),
        (RawPool::Sqlite(_), false) => "DROP TRIGGER reject_worker_report;".into(),
        (RawPool::Postgres(_), true) => format!(
            "CREATE FUNCTION reject_worker_report_fn() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected report write failure'; END $$; CREATE TRIGGER reject_worker_report BEFORE INSERT ON {table} FOR EACH ROW EXECUTE FUNCTION reject_worker_report_fn();"
        ),
        (RawPool::Postgres(_), false) => format!(
            "DROP TRIGGER reject_worker_report ON {table}; DROP FUNCTION reject_worker_report_fn();"
        ),
    };
    match &b.raw {
        RawPool::Sqlite(pool) => {
            sqlx::raw_sql(sqlx::AssertSqlSafe(sql.as_str()))
                .execute(pool)
                .await
                .unwrap();
        }
        RawPool::Postgres(pool) => {
            sqlx::raw_sql(sqlx::AssertSqlSafe(sql.as_str()))
                .execute(pool)
                .await
                .unwrap();
        }
    }
}

orch8_storage::backend_test!(async fn report_insert_failure_rolls_back_success_and_failure_acceptance(b) {
    let (instance,task,claim)=fixture(b.storage.as_ref(),false).await;
    report_fault(&b,"worker_report_intents",true).await;
    let services=WorkerCompletionServices::new(b.storage.as_ref());
    let command=CompleteCommand { report:report(&instance,&task,&claim),output:Ok(json!({"value":1})),logs:&[],bound_browser:false,traceparent:None };
    assert!(complete(&services,command).await.is_err());
    assert!(b.storage.get_worker_accepted_outcome(Some(&instance.tenant_id),task.id,&claim).await.unwrap().is_none());
    let command=FailCommand { report:report(&instance,&task,&claim),message:"failed",retryable:false,error_code:None,logs:&[] };
    assert!(fail(&services,command).await.is_err());
    assert!(b.storage.get_worker_resolution_outcome(Some(&instance.tenant_id),task.id,Some(&claim)).await.unwrap().is_none());
    assert_eq!(b.storage.get_worker_task(task.id).await.unwrap().unwrap().state,WorkerTaskState::Claimed);
    assert_eq!(b.storage.get_instance(instance.id).await.unwrap().unwrap().state,InstanceState::Waiting);
    report_fault(&b,"worker_report_intents",false).await;
} );

orch8_storage::backend_test!(async fn report_apply_rollback_and_restart_do_not_lose_or_duplicate_logs(b) {
    let (instance,task,claim)=fixture(b.storage.as_ref(),false).await;
    report_fault(&b,"audit_log",true).await;
    let logs=vec![StepLogEntry { ts:Utc::now(),level:"info".into(),message:"WORKER_REPORT_LOG_CANARY".into() }];
    let services=WorkerCompletionServices::new(b.storage.as_ref());
    let command=CompleteCommand { report:report(&instance,&task,&claim),output:Ok(json!({"value":1})),logs:&logs,bound_browser:false,traceparent:None };
    assert!(complete(&services,command).await.is_err());
    assert!(b.storage.get_worker_accepted_outcome(Some(&instance.tenant_id),task.id,&claim).await.unwrap().is_some());
    assert!(b.storage.list_step_logs(instance.id).await.unwrap().is_empty());
    report_fault(&b,"audit_log",false).await;
    b.raw.backdate("worker_report_intents","lease_until","task_id",&task.id.to_string(),Utc::now()-chrono::Duration::seconds(1)).await;
    assert_eq!(recover_reports(&services,Some(task.id),1).await.unwrap(),1);
    assert_eq!(b.storage.list_step_logs(instance.id).await.unwrap().len(),1);
    assert_eq!(recover_reports(&services,Some(task.id),1).await.unwrap(),0);
} );

orch8_storage::backend_test!(async fn report_application_commit_ack_loss_recovers_once(b) {
    use orch8_storage::testing::faulty::FaultStorage;
    let (instance,task,claim)=fixture(b.storage.as_ref(),false).await;
    let (wrapped,faults)=FaultStorage::wrap(b.storage.clone());
    faults.on("apply_worker_report").times(1).fail_after_commit(StorageError::Connection("simulated crash after commit".into()));
    let logs=vec![StepLogEntry { ts:Utc::now(),level:"info".into(),message:"REPORT_CRASH_CANARY".into() }];
    let services=WorkerCompletionServices::new(wrapped.as_ref());
    let command=CompleteCommand { report:report(&instance,&task,&claim),output:Ok(json!({"value":1})),logs:&logs,bound_browser:false,traceparent:None };
    assert!(complete(&services,command).await.is_err());
    assert_eq!(b.storage.list_step_logs(instance.id).await.unwrap().len(),1);
    b.raw.backdate("worker_report_intents","lease_until","task_id",&task.id.to_string(),Utc::now()-chrono::Duration::seconds(1)).await;
    let restarted=WorkerCompletionServices::new(b.storage.as_ref());
    assert_eq!(recover_reports(&restarted,None,10).await.unwrap(),1);
    assert_eq!(b.storage.list_step_logs(instance.id).await.unwrap().len(),1);
    assert_eq!(b.storage.list_audit_log(instance.id,100).await.unwrap().iter().filter(|entry|entry.event_type==crate::provenance::WORKER_OUTPUT_PROVENANCE_EVENT).count(),1);
} );

orch8_storage::backend_test!(async fn breaker_receipt_survives_persistence_ack_loss_without_double_counting(b) {
    use orch8_storage::testing::faulty::FaultStorage;
    let (instance,task,claim)=fixture(b.storage.as_ref(),false).await;
    let (wrapped,faults)=FaultStorage::wrap(b.storage.clone());
    faults.on("commit_worker_report_accounting").times(1).fail_after_commit(StorageError::Connection("lost breaker commit acknowledgement".into()));
    let registry=CircuitBreakerRegistry::new(1,60).with_storage(b.storage.clone());
    let mut services=WorkerCompletionServices::new(wrapped.as_ref());
    services.circuit_breakers=Some(&registry);
    let command=FailCommand { report:report(&instance,&task,&claim),message:"reported",retryable:true,error_code:None,logs:&[] };
    assert!(fail(&services,command).await.is_err());
    assert_eq!(b.storage.list_open_circuit_breakers().await.unwrap()[0].failure_count,1);
    b.raw.backdate("worker_report_intents","lease_until","task_id",&task.id.to_string(),Utc::now()-chrono::Duration::seconds(1)).await;
    let restarted_registry=CircuitBreakerRegistry::new(1,60).with_storage(b.storage.clone());
    restarted_registry.load_from_storage().await;
    let mut restarted=WorkerCompletionServices::new(b.storage.as_ref());
    restarted.circuit_breakers=Some(&restarted_registry);
    recover_reports(&restarted,None,10).await.unwrap();
    assert_eq!(restarted_registry.get(&instance.tenant_id,"external").unwrap().failure_count,1);
    assert_eq!(b.storage.list_open_circuit_breakers().await.unwrap()[0].failure_count,1);
} );

async fn success_replay_after_new_open(
    b: orch8_storage::testing::backends::TestBackend,
    after_commit: bool,
) {
    use orch8_storage::testing::faulty::FaultStorage;
    use orch8_types::circuit_breaker::BreakerState;
    let (instance, task, claim) = fixture(b.storage.as_ref(), false).await;
    let (wrapped, injections) = FaultStorage::wrap(b.storage.clone());
    if after_commit {
        injections
            .on("commit_worker_report_accounting")
            .times(1)
            .fail_after_commit(StorageError::Connection(
                "lost success accounting acknowledgement".into(),
            ));
    } else {
        injections
            .on("commit_worker_report_accounting")
            .times(1)
            .fail_transient();
    }
    let registry = CircuitBreakerRegistry::new(1, 60).with_storage(b.storage.clone());
    let mut services = WorkerCompletionServices::new(wrapped.as_ref());
    services.circuit_breakers = Some(&registry);
    let command = CompleteCommand {
        report: report(&instance, &task, &claim),
        output: Ok(json!({"value":1})),
        logs: &[],
        bound_browser: false,
        traceparent: None,
    };
    assert!(complete(&services, command).await.is_err());
    registry.record_failure(&instance.tenant_id, "external");
    registry.flush().await; // This registry is retired immediately after this test crash boundary.
    b.raw
        .backdate(
            "worker_report_intents",
            "lease_until",
            "task_id",
            &task.id.to_string(),
            Utc::now() - chrono::Duration::seconds(1),
        )
        .await;
    let restarted_registry = CircuitBreakerRegistry::new(1, 60).with_storage(b.storage.clone());
    restarted_registry.load_from_storage().await;
    let mut restarted = WorkerCompletionServices::new(b.storage.as_ref());
    restarted.circuit_breakers = Some(&restarted_registry);
    recover_reports(&restarted, None, 10).await.unwrap();
    assert_eq!(
        restarted_registry
            .get(&instance.tenant_id, "external")
            .unwrap()
            .state,
        BreakerState::Open
    );
    assert_eq!(
        b.storage.list_open_circuit_breakers().await.unwrap().len(),
        1
    );
}

orch8_storage::backend_test!(async fn old_success_accounting_replay_cannot_clear_a_later_persisted_open(b){Box::pin(success_replay_after_new_open(b,true)).await;});
orch8_storage::backend_test!(async fn uncommitted_old_success_cannot_clear_a_later_open_after_restart(b){Box::pin(success_replay_after_new_open(b,false)).await;});

orch8_storage::backend_test!(async fn report_payload_is_sealed_and_a_retired_lease_cannot_apply_or_ack(b) {
    use orch8_storage::testing::backends::RawPool;
    let (instance,task,claim)=fixture(b.storage.as_ref(),false).await;
    let logs=vec![StepLogEntry { ts:Utc::now(),level:"info".into(),message:"REPORT_AT_REST_CANARY".into() }];
    let submission=orch8_storage::worker_report::WorkerReportSubmission::new(&instance,&task,orch8_storage::worker_report::WorkerReportKind::Completed,&logs,false,None).unwrap();
    let completion=orch8_storage::worker_outcome::WorkerCompletion::new(json!({"result":true})).with_report(submission);
    assert!(b.storage.accept_reported_worker_completion(task.id,&claim,&completion).await.unwrap());
    let raw=match &b.raw {
        RawPool::Sqlite(pool)=>sqlx::query_scalar::<_,String>("SELECT record FROM worker_report_intents WHERE task_id=?1").bind(task.id.to_string()).fetch_one(pool).await.unwrap(),
        RawPool::Postgres(pool)=>sqlx::query_scalar::<_,serde_json::Value>("SELECT record FROM worker_report_intents WHERE task_id=$1").bind(task.id).fetch_one(pool).await.unwrap().to_string(),
    };
    assert_eq!(raw.contains("REPORT_AT_REST_CANARY"),!b.kind.is_encrypted());
    let now=Utc::now();
    let old=b.storage.claim_worker_reports(now,now+chrono::Duration::seconds(60),Some(task.id),1).await.unwrap().pop().unwrap();
    assert_eq!(old.report.data().unwrap().logs[0].message,"REPORT_AT_REST_CANARY");
    b.raw.backdate("worker_report_intents","lease_until","task_id",&task.id.to_string(),now-chrono::Duration::seconds(1)).await;
    let current=b.storage.claim_worker_reports(now,now+chrono::Duration::seconds(60),Some(task.id),1).await.unwrap().pop().unwrap();
    assert_ne!(old.lease_token,current.lease_token);
    let services=WorkerCompletionServices::new(b.storage.as_ref());
    let data=old.report.data().unwrap();
    let (audit,provenance)=prepare_report_provenance(&services,&old,&data).await.unwrap();
    let application=orch8_storage::worker_report::WorkerReportApplication { claim:old.clone(),logs:data.logs,audit,provenance };
    assert!(!b.storage.apply_worker_report(&application).await.unwrap());
    assert!(!b.storage.ack_worker_report(&old).await.unwrap());
} );

orch8_storage::backend_test!(async fn accepted_failures_reserve_order_without_dropping_earlier_unaccounted_failures(b) {
    use orch8_storage::testing::faulty::FaultStorage;
    use orch8_types::circuit_breaker::BreakerState;
    let (wrapped,faults)=FaultStorage::wrap(b.storage.clone());
    faults.on("claim_worker_reports").times(3).fail_transient();
    let registry=CircuitBreakerRegistry::new(3,60).with_storage(b.storage.clone());
    let mut deferred=WorkerCompletionServices::new(wrapped.as_ref());
    deferred.circuit_breakers=Some(&registry);
    let mut tenant=None;
    for _ in 0..3 {
        let (instance,task,claim)=fixture(b.storage.as_ref(),false).await;
        tenant=Some(instance.tenant_id.clone());
        let command=FailCommand {report:report(&instance,&task,&claim),message:"dependency unavailable",retryable:true,error_code:None,logs:&[]};
        assert!(fail(&deferred,command).await.is_err());
    }
    let tenant=tenant.unwrap();
    assert!(registry.get(&tenant,"external").is_none());
    let mut recovery=WorkerCompletionServices::new(b.storage.as_ref());
    recovery.circuit_breakers=Some(&registry);
    assert_eq!(recover_reports(&recovery,None,10).await.unwrap(),3);
    let state=registry.get(&tenant,"external").unwrap();
    assert_eq!(state.failure_count,3);
    assert_eq!(state.state,BreakerState::Open);
    assert_eq!(b.storage.list_open_circuit_breakers().await.unwrap()[0].failure_count,3);
} );

orch8_storage::backend_test!(async fn pending_reports_fence_native_gc_and_sequence_delete_until_recovery(b) {
    use orch8_storage::testing::faulty::FaultStorage;
    for admitted in [false,true] {
        let (instance,task,claim)=fixture_mode(b.storage.as_ref(),false,admitted).await;
        assert_eq!(async { b.storage.continuity()?.get_continuity_execution_by_instance(&instance.tenant_id,instance.id).await }.await.unwrap().is_some(),admitted);
        let (wrapped,faults)=FaultStorage::wrap(b.storage.clone());
        faults.on("apply_worker_report").times(1).fail_transient();
        let services=WorkerCompletionServices::new(wrapped.as_ref());
        let logs=vec![StepLogEntry {ts:Utc::now(),level:"info".into(),message:"retained pending native report".into()}];
        let command=CompleteCommand {report:report(&instance,&task,&claim),output:Ok(json!({"done":true})),logs:&logs,bound_browser:false,traceparent:None};
        assert!(complete(&services,command).await.is_err());
        // Native accepted-outcome recovery is independent of report delivery.
        crate::delegation::integrate_completed_worker_outcome(b.storage.as_ref(),&instance.tenant_id,task.id,&claim,0).await.unwrap();
        // Ordinary worker integration schedules evaluator continuation; only a
        // delegation proxy terminalizes directly. End this fixture through a
        // guarded lifecycle command before testing terminal-instance retention.
        assert_eq!(b.storage.get_instance(instance.id).await.unwrap().unwrap().state,InstanceState::Scheduled);
        crate::lifecycle::transition_instance(b.storage.as_ref(),instance.id,Some(&instance.tenant_id),InstanceState::Scheduled,InstanceState::Cancelled,None).await.unwrap();
        assert_eq!(b.storage.get_instance(instance.id).await.unwrap().unwrap().state,InstanceState::Cancelled);
        // This fixture has no parent, compensation/cancel handler or webhook.
        // Cleanup is claimable only after compensation settles, so drain the
        // dependent no-op policy batches to isolate report retention from GC.
        orch8_storage::testing::fixtures::acknowledge_terminal_policies(b.storage.as_ref()).await;
        let neighbor_sequence=SequenceBuilder::new("worker-command").build();
        b.storage.create_sequence(&neighbor_sequence).await.unwrap();
        let neighbor=InstanceBuilder::for_sequence(&neighbor_sequence).state(InstanceState::Completed).build();
        b.storage.create_instance(&neighbor).await.unwrap();
        let cutoff=Utc::now()+chrono::Duration::days(1);
        assert!(!async { b.storage.resources()?.list_artifact_gc_candidates(cutoff,100).await }.await.unwrap().contains(&instance.id));
        let candidates=async { b.storage.resources()?.list_instance_gc_candidates(cutoff,100).await }.await.unwrap();
        assert!(!candidates.contains(&instance.id));
        assert!(candidates.contains(&neighbor.id));
        assert!(matches!(b.storage.delete_sequence(instance.sequence_id).await,Err(StorageError::Conflict(_))));
        assert_eq!(async { b.storage.resources()?.purge_terminal_instances(&[instance.id,neighbor.id]).await }.await.unwrap(),1);
        assert!(b.storage.get_instance(instance.id).await.unwrap().is_some());
        assert_eq!(async { b.storage.continuity()?.get_continuity_execution_by_instance(&instance.tenant_id,instance.id).await }.await.unwrap().is_some(),admitted);
        b.raw.backdate("worker_report_intents","lease_until","task_id",&task.id.to_string(),Utc::now()-chrono::Duration::seconds(1)).await;
        let recovery=WorkerCompletionServices::new(b.storage.as_ref());
        assert_eq!(recover_reports(&recovery,Some(task.id),1).await.unwrap(),1);
        assert_eq!(b.storage.list_step_logs(instance.id).await.unwrap().len(),1);
        assert!(async { b.storage.resources()?.list_instance_gc_candidates(cutoff,100).await }.await.unwrap().contains(&instance.id), "report recovery should release native retention (admitted={admitted})");
        assert_eq!(async { b.storage.resources()?.purge_terminal_instances(&[instance.id]).await }.await.unwrap(),1);
        assert!(b.storage.list_step_logs(instance.id).await.unwrap().is_empty());
        assert!(b.storage.list_audit_log(instance.id,100).await.unwrap().is_empty());
        assert!(async { b.storage.continuity()?.get_continuity_execution_by_instance(&instance.tenant_id,instance.id).await }.await.unwrap().is_none());
        b.storage.delete_sequence(instance.sequence_id).await.unwrap();
        assert_eq!(recover_reports(&recovery,Some(task.id),1).await.unwrap(),0);
    }
} );

async fn later_failure_waits_for_earlier_report(
    b: orch8_storage::testing::backends::TestBackend,
    lease_earlier: bool,
) {
    use orch8_storage::testing::faulty::FaultStorage;
    use orch8_types::circuit_breaker::BreakerState;
    let (instance_a, task_a, claim_a) = fixture(b.storage.as_ref(), false).await;
    let (instance_b, task_b, claim_b) = fixture(b.storage.as_ref(), false).await;
    assert_eq!(instance_a.tenant_id, instance_b.tenant_id);
    let registry = CircuitBreakerRegistry::new(2, 60).with_storage(b.storage.clone());
    let (wrapped, faults) = FaultStorage::wrap(b.storage.clone());
    faults.on("claim_worker_reports").times(1).fail_transient();
    let mut deferred = WorkerCompletionServices::new(wrapped.as_ref());
    deferred.circuit_breakers = Some(&registry);
    assert!(
        fail(
            &deferred,
            FailCommand {
                report: report(&instance_a, &task_a, &claim_a),
                message: "first failure",
                retryable: true,
                error_code: None,
                logs: &[],
            }
        )
        .await
        .is_err()
    );
    if lease_earlier {
        let now = Utc::now();
        assert_eq!(
            b.storage
                .claim_worker_reports(now, now + chrono::Duration::seconds(60), Some(task_a.id), 1)
                .await
                .unwrap()
                .len(),
            1
        );
    }
    let mut services = WorkerCompletionServices::new(b.storage.as_ref());
    services.circuit_breakers = Some(&registry);
    // Acceptance is successful even though its accounting must await A.
    assert_eq!(
        fail(
            &services,
            FailCommand {
                report: report(&instance_b, &task_b, &claim_b),
                message: "second failure",
                retryable: true,
                error_code: None,
                logs: &[],
            }
        )
        .await
        .unwrap(),
        WorkerReportOutcome::Accepted
    );
    assert!(registry.get(&instance_a.tenant_id, "external").is_none());
    assert_eq!(
        recover_reports(&services, Some(task_b.id), 1)
            .await
            .unwrap(),
        0
    );
    if lease_earlier {
        assert_eq!(recover_reports(&services, None, 10).await.unwrap(), 0);
        b.raw
            .backdate(
                "worker_report_intents",
                "lease_until",
                "task_id",
                &task_a.id.to_string(),
                Utc::now() - chrono::Duration::seconds(1),
            )
            .await;
    }
    assert_eq!(recover_reports(&services, None, 10).await.unwrap(), 2);
    let state = registry.get(&instance_a.tenant_id, "external").unwrap();
    assert_eq!(state.failure_count, 2);
    assert_eq!(state.state, BreakerState::Open);
    assert_eq!(
        b.storage.list_open_circuit_breakers().await.unwrap()[0].failure_count,
        2
    );
    assert_eq!(recover_reports(&services, None, 10).await.unwrap(), 0);
}

orch8_storage::backend_test!(async fn later_task_failure_cannot_overtake_a_deferred_failure(b) {
    later_failure_waits_for_earlier_report(b, false).await;
});
orch8_storage::backend_test!(async fn later_task_failure_cannot_overtake_a_leased_failure(b) {
    later_failure_waits_for_earlier_report(b, true).await;
});

#[allow(clippy::too_many_lines)] // Keeps issued claims, DB accounting and live projection assertions in one race scenario.
async fn preexisting_out_of_order_claim(b: orch8_storage::testing::backends::TestBackend) {
    use orch8_storage::testing::{backends::RawPool, faulty::FaultStorage};
    use orch8_types::circuit_breaker::BreakerState;
    let (instance_a, task_a, claim_a) = fixture(b.storage.as_ref(), false).await;
    let (instance_b, task_b, claim_b) = fixture(b.storage.as_ref(), false).await;
    let registry = CircuitBreakerRegistry::new(2, 60).with_storage(b.storage.clone());
    let (wrapped, faults) = FaultStorage::wrap(b.storage.clone());
    faults.on("claim_worker_reports").times(2).fail_transient();
    let mut deferred = WorkerCompletionServices::new(wrapped.as_ref());
    deferred.circuit_breakers = Some(&registry);
    for (instance, task, claim) in [
        (&instance_a, &task_a, &claim_a),
        (&instance_b, &task_b, &claim_b),
    ] {
        assert!(
            fail(
                &deferred,
                FailCommand {
                    report: report(instance, task, claim),
                    message: "failed",
                    retryable: true,
                    error_code: None,
                    logs: &[]
                }
            )
            .await
            .is_err()
        );
    }
    // Emulate a claim issued by a pre-ordering consumer, before A was accounted.
    let applied = true;
    match &b.raw {
        RawPool::Sqlite(pool) => {
            sqlx::query("UPDATE worker_report_intents SET breaker_applied=?1 WHERE task_id=?2")
                .bind(applied)
                .bind(task_a.id.to_string())
                .execute(pool)
                .await
                .unwrap();
        }
        RawPool::Postgres(pool) => {
            sqlx::query("UPDATE worker_report_intents SET breaker_applied=$1 WHERE task_id=$2")
                .bind(applied)
                .bind(task_a.id)
                .execute(pool)
                .await
                .unwrap();
        }
    }
    // Keep the claim in this test's scope while restoring A below.
    let now = Utc::now();
    let claim = b
        .storage
        .claim_worker_reports(now, now + chrono::Duration::seconds(60), Some(task_b.id), 1)
        .await
        .unwrap()
        .pop()
        .unwrap();
    // Application is independent of accounting order.
    let services = WorkerCompletionServices::new(b.storage.as_ref());
    let data = claim.report.data().unwrap();
    let (audit, provenance) = prepare_report_provenance(&services, &claim, &data)
        .await
        .unwrap();
    assert!(
        b.storage
            .apply_worker_report(&orch8_storage::worker_report::WorkerReportApplication {
                claim: claim.clone(),
                logs: data.logs,
                audit,
                provenance
            })
            .await
            .unwrap()
    );
    // Restore A before attempting either accounting boundary.
    match &b.raw {
        RawPool::Sqlite(pool) => {
            sqlx::query("UPDATE worker_report_intents SET breaker_applied=0 WHERE task_id=?1")
                .bind(task_a.id.to_string())
                .execute(pool)
                .await
                .unwrap();
        }
        RawPool::Postgres(pool) => {
            sqlx::query("UPDATE worker_report_intents SET breaker_applied=FALSE WHERE task_id=$1")
                .bind(task_a.id)
                .execute(pool)
                .await
                .unwrap();
        }
    }
    assert!(
        !registry
            .worker_report_event(b.storage.as_ref(), &claim)
            .await
            .unwrap()
    );
    assert!(registry.get(&instance_a.tenant_id, "external").is_none());
    assert!(
        !b.storage
            .commit_worker_report_accounting(&claim, None)
            .await
            .unwrap()
    );
    let mut recovery = WorkerCompletionServices::new(b.storage.as_ref());
    recovery.circuit_breakers = Some(&registry);
    assert_eq!(
        recover_reports(&recovery, Some(task_a.id), 1)
            .await
            .unwrap(),
        1
    );
    assert!(
        registry
            .worker_report_event(b.storage.as_ref(), &claim)
            .await
            .unwrap()
    );
    assert!(b.storage.ack_worker_report(&claim).await.unwrap());
    let state = registry.get(&instance_a.tenant_id, "external").unwrap();
    assert_eq!(state.failure_count, 2);
    assert_eq!(state.state, BreakerState::Open);
}

orch8_storage::backend_test!(async fn preexisting_out_of_order_claim_cannot_project_or_commit_accounting(b) {
    preexisting_out_of_order_claim(b).await;
});
