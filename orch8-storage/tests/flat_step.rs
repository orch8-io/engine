//! Fused `PostgreSQL` commands must retain replay, claim, tenant and enrollment fences.
#![cfg(feature = "postgres")]
use chrono::Utc;
use orch8_storage::{
    backend_test,
    flat_step::{FlatFinish, FlatPrepare, FlatPrepared},
    testing::{
        backends::{RawPool, TestBackend},
        fixtures::{InstanceBuilder, SequenceBuilder},
    },
};
use orch8_types::{
    continuity::{ContinuityExecution, ContinuityId, ExecutionEpoch, OwnershipState, RuntimeId},
    ids::{BlockId, TenantId},
    instance::InstanceState,
    output::BlockOutput,
};
use serde_json::json;
use std::time::Duration;
use uuid::Uuid;

const CANARY: &str = "flat-step-private-canary-239813";
fn pool(b: &TestBackend) -> &sqlx::PgPool {
    let RawPool::Postgres(pool) = &b.raw else {
        panic!("PostgreSQL only")
    };
    pool
}
async fn commands(b: &TestBackend) -> (FlatPrepare, FlatFinish) {
    let sequence = SequenceBuilder::new("flat-fences")
        .step("work", "noop")
        .build();
    b.storage.create_sequence(&sequence).await.unwrap();
    let mut instance = InstanceBuilder::for_sequence(&sequence)
        .due_now()
        .data(json!({"canary":CANARY}))
        .build();
    let run_id = Uuid::now_v7().to_string();
    instance.context.runtime.run_id = Some(run_id.clone());
    b.storage.create_instance(&instance).await.unwrap();
    let now = Utc::now() + chrono::Duration::seconds(1);
    let running = b
        .storage
        .claim_due_instances(now, 1, 0)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(running.id, instance.id);
    let sentinel = BlockOutput {
        id: Uuid::now_v7(),
        instance_id: instance.id,
        block_id: BlockId::new("work"),
        output: json!({"sentinel":CANARY}),
        output_ref: Some("__in_progress__".into()),
        output_size: 0,
        attempt: 0,
        created_at: now,
    };
    let prepare = FlatPrepare {
        operation_id: Uuid::now_v7(),
        tenant_id: instance.tenant_id.clone(),
        instance_id: instance.id,
        claim_token: running.claimed_at.unwrap(),
        run_id: run_id.clone(),
        metadata: running.metadata,
        sentinel: sentinel.clone(),
        now,
        event: json!({"context":CANARY}),
        sentinel_event: json!({"sentinel":CANARY}),
    };
    let operation_id = Uuid::now_v7();
    let output = BlockOutput {
        id: operation_id,
        instance_id: instance.id,
        block_id: BlockId::new("work"),
        output: json!({"output":CANARY}),
        output_ref: None,
        output_size: 64,
        attempt: 0,
        created_at: now,
    };
    let finish = FlatFinish {
        max_steps: 0,
        operation_id,
        prepare_operation_id: prepare.operation_id,
        tenant_id: instance.tenant_id,
        instance_id: instance.id,
        claim_token: prepare.claim_token,
        run_id,
        sentinel_id: sentinel.id,
        output,
        now,
        output_event: json!({"output":CANARY}),
        context_event: json!({"context":CANARY}),
        sentinel_removed_event: json!({"sentinel":CANARY}),
        yield_event: json!({"yield":CANARY}),
    };
    (prepare, finish)
}
async fn version(b: &TestBackend, p: &FlatPrepare) -> i64 {
    sqlx::query_scalar("SELECT mutation_version FROM task_instances WHERE id=$1")
        .bind(p.instance_id.into_uuid())
        .fetch_one(pool(b))
        .await
        .unwrap()
}
async fn rows(b: &TestBackend, p: &FlatPrepare, table: &str) -> i64 {
    let sql = match table {
        "outputs" => "SELECT COUNT(*) FROM block_outputs WHERE instance_id=$1",
        "receipts" => "SELECT COUNT(*) FROM instance_tx_receipts WHERE instance_id=$1",
        "events" => "SELECT COUNT(*) FROM instance_events WHERE instance_id=$1",
        _ => unreachable!(),
    };
    sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .bind(p.instance_id.into_uuid())
        .fetch_one(pool(b))
        .await
        .unwrap()
}
async fn assert_sealed(b: &TestBackend, p: &FlatPrepare) {
    if !b.kind.is_encrypted() {
        return;
    }
    let raw:String=sqlx::query_scalar("SELECT string_agg(value,' ') FROM (SELECT context::text AS value FROM task_instances WHERE id=$1 UNION ALL SELECT output::text FROM block_outputs WHERE instance_id=$1 UNION ALL SELECT record::text FROM instance_events WHERE instance_id=$1) values_at_rest").bind(p.instance_id.into_uuid()).fetch_one(pool(b)).await.unwrap();
    assert!(
        !raw.contains(CANARY),
        "context, outputs and typed events must remain sealed"
    );
    assert!(raw.contains("enc:v2:"));
}
fn owner(p: &FlatPrepare) -> ContinuityExecution {
    ContinuityExecution {
        continuity_id: ContinuityId::new(),
        tenant_id: p.tenant_id.clone(),
        current_instance_id: p.instance_id,
        owner_runtime_id: RuntimeId::new(),
        epoch: ExecutionEpoch::initial(),
        state: OwnershipState::Owned,
        updated_at: Utc::now(),
    }
}

backend_test!(kinds=[postgres,encrypted_postgres],async fn replay_never_duplicates_sentinels_outputs_versions_or_counters_even_after_pause(b) {
    let (prepare,finish)=commands(&b).await;
    let mut run=b.storage.begin_flat_run().await.unwrap().expect("native PostgreSQL fused API");
    let FlatPrepared::Ready(context)=run.prepare(&prepare).await.unwrap() else {panic!("fresh preparation must be ready")};
    assert_eq!(context.data["canary"],CANARY);
    let prepared_version=version(&b,&prepare).await;
    let events=rows(&b,&prepare,"events").await;
    assert!(matches!(run.prepare(&prepare).await.unwrap(),FlatPrepared::Ready(_)));
    assert_eq!(version(&b,&prepare).await,prepared_version);
    assert_eq!(rows(&b,&prepare,"outputs").await,1);
    assert_eq!(rows(&b,&prepare,"events").await,events);
    assert_sealed(&b,&prepare).await;
    let mut changed_prepare=prepare.clone();changed_prepare.sentinel.output=json!({"different":"payload"});
    assert!(run.prepare(&changed_prepare).await.is_err(),"same operation with changed plaintext must reject");
    let first=run.finish(&finish).await.unwrap();assert_eq!(first.total_steps,1);assert!(!first.replayed);
    let finished_version=version(&b,&prepare).await;let finished_events=rows(&b,&prepare,"events").await;
    let replay=run.finish(&finish).await.unwrap();assert!(replay.replayed);assert_eq!(replay.total_steps,1);
    assert_eq!(version(&b,&prepare).await,finished_version);
    assert_eq!(rows(&b,&prepare,"outputs").await,1);assert_eq!(rows(&b,&prepare,"receipts").await,2);
    assert_eq!(rows(&b,&prepare,"events").await,finished_events);
    assert!(b.storage.conditional_update_claimed_instance_state(prepare.instance_id,prepare.claim_token,InstanceState::Running,InstanceState::Paused,None).await.unwrap());
    let paused_version=version(&b,&prepare).await;
    assert!(run.finish(&finish).await.unwrap().replayed,"committed receipt remains replayable after operator pause");
    assert_eq!(version(&b,&prepare).await,paused_version);
    let mut changed=finish.clone();changed.output.output=json!({"changed":true});
    assert!(run.finish(&changed).await.is_err());
    let current=b.storage.get_instance(prepare.instance_id).await.unwrap().unwrap();
    assert_eq!(current.state,InstanceState::Paused);assert_eq!(current.context.runtime.total_steps_executed,1);
    let output=b.storage.get_block_output(prepare.instance_id,&BlockId::new("work")).await.unwrap().unwrap();assert_eq!(output.output,json!({"output":CANARY}));
    assert_sealed(&b,&prepare).await;
});

backend_test!(kinds=[postgres,encrypted_postgres],async fn replacing_claim_rejects_original_and_forged_new_claim_using_old_preparation(b) {
    let (prepare,finish)=commands(&b).await;
    let mut run=b.storage.begin_flat_run().await.unwrap().unwrap();
    assert!(matches!(run.prepare(&prepare).await.unwrap(),FlatPrepared::Ready(_)));
    let next=prepare.claim_token+chrono::Duration::seconds(2);
    assert!(b.storage.conditional_update_claimed_instance_state(prepare.instance_id,prepare.claim_token,InstanceState::Running,InstanceState::Scheduled,Some(next)).await.unwrap());
    let replacement=b.storage.claim_due_instances(next,1,0).await.unwrap().pop().unwrap().claimed_at.unwrap();assert_ne!(replacement,prepare.claim_token);
    let baseline=version(&b,&prepare).await;
    assert!(matches!(run.prepare(&prepare).await.unwrap(),FlatPrepared::Lost));
    assert!(run.finish(&finish).await.is_err());
    let mut forged=finish.clone();forged.claim_token=replacement;
    assert!(run.finish(&forged).await.is_err(),"new claim cannot reuse previous claim's sentinel receipt");
    assert_eq!(version(&b,&prepare).await,baseline);assert_eq!(rows(&b,&prepare,"outputs").await,1);
    assert_eq!(b.storage.get_instance(prepare.instance_id).await.unwrap().unwrap().context.runtime.total_steps_executed,0);
});

backend_test!(kinds=[postgres,encrypted_postgres],async fn foreign_tenant_and_unprepared_block_never_write_outputs(b) {
    let (prepare,finish)=commands(&b).await;let mut run=b.storage.begin_flat_run().await.unwrap().unwrap();
    let before=version(&b,&prepare).await;
    let mut foreign=prepare.clone();foreign.tenant_id=TenantId::unchecked("foreign");
    assert!(matches!(run.prepare(&foreign).await.unwrap(),FlatPrepared::Lost));assert_eq!(version(&b,&prepare).await,before);
    assert!(matches!(run.prepare(&prepare).await.unwrap(),FlatPrepared::Ready(_)));
    let baseline=version(&b,&prepare).await;
    let mut bad=finish.clone();bad.tenant_id=foreign.tenant_id;assert!(run.finish(&bad).await.is_err());
    bad=finish.clone();bad.output.block_id=BlockId::new("unprepared");assert!(run.finish(&bad).await.is_err());
    assert_eq!(version(&b,&prepare).await,baseline);assert_eq!(rows(&b,&prepare,"outputs").await,1);assert_eq!(rows(&b,&prepare,"receipts").await,1);
});

backend_test!(kinds=[postgres,encrypted_postgres],async fn owner_enrollment_or_new_policy_after_prepare_blocks_completion(b) {
    for enrollment in [true,false] {
        let (prepare,finish)=commands(&b).await;let mut run=b.storage.begin_flat_run().await.unwrap().unwrap();assert!(matches!(run.prepare(&prepare).await.unwrap(),FlatPrepared::Ready(_)));
        if enrollment { b.storage.continuity().unwrap().create_continuity_execution(&owner(&prepare)).await.unwrap(); }
        else { sqlx::query("INSERT INTO placement_policies(tenant_id,policies) VALUES($1,$2)").bind(prepare.tenant_id.as_str()).bind(json!({"items":[{"id":"new-policy"}]})).execute(pool(&b)).await.unwrap(); }
        let baseline=version(&b,&prepare).await;
        assert!(run.finish(&finish).await.is_err(),"new enrollment/policy must be consulted at completion");
        assert_eq!(version(&b,&prepare).await,baseline);assert_eq!(rows(&b,&prepare,"outputs").await,1);
        // The next iteration uses the same tenant; remove only the policy fixture.
        sqlx::query("DELETE FROM placement_policies WHERE tenant_id=$1").bind(prepare.tenant_id.as_str()).execute(pool(&b)).await.unwrap();
        // Stop this still-Running fixture before another claim sweep.
        b.storage.conditional_update_claimed_instance_state(prepare.instance_id,prepare.claim_token,InstanceState::Running,InstanceState::Paused,None).await.unwrap();
    }
});

async fn wait_for_blocked_finish(pool: &sqlx::PgPool, blocker: i32) {
    tokio::time::timeout(Duration::from_secs(10),async {
        loop {
            let waiting:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid)) AND query LIKE '%orch8_finish_flat_step%')").bind(blocker).fetch_one(pool).await.unwrap();
            if waiting{return;}
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.expect("finish must actually wait behind enrollment/policy writer lock");
}
backend_test!(kinds=[postgres,encrypted_postgres],async fn completion_waiting_on_policy_or_owner_writer_rechecks_committed_authority(b) {
    for enrollment in [true,false] {
        let (prepare,finish)=commands(&b).await;let mut run=b.storage.begin_flat_run().await.unwrap().unwrap();assert!(matches!(run.prepare(&prepare).await.unwrap(),FlatPrepared::Ready(_)));
        let mut writer=pool(&b).begin().await.unwrap();
        let blocker:i32=sqlx::query_scalar("SELECT pg_backend_pid()").fetch_one(&mut *writer).await.unwrap();
        if enrollment {
            let key=serde_json::to_string(&("orch8-continuity-instance",prepare.tenant_id.as_str(),prepare.instance_id)).unwrap();
            sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1,0))").bind(key).execute(&mut *writer).await.unwrap();
            let owner=owner(&prepare);
            sqlx::query("INSERT INTO continuity_executions(continuity_id,tenant_id,epoch,owner_runtime_id,state,record,updated_at) VALUES($1,$2,0,$3,'owned',$4,$5)").bind(owner.continuity_id.into_uuid()).bind(owner.tenant_id.as_str()).bind(owner.owner_runtime_id.into_uuid()).bind(serde_json::to_value(&owner).unwrap()).bind(owner.updated_at).execute(&mut *writer).await.unwrap();
        } else {
            // The BEFORE INSERT trigger must take the exclusive lock even
            // though no placement-policy row existed at preparation time.
            sqlx::query("INSERT INTO placement_policies(tenant_id,policies) VALUES($1,$2)").bind(prepare.tenant_id.as_str()).bind(json!({"items":[{"id":"new-policy"}]})).execute(&mut *writer).await.unwrap();
        }
        let task=tokio::spawn(async move {run.finish(&finish).await});
        wait_for_blocked_finish(pool(&b),blocker).await;
        writer.commit().await.unwrap();
        assert!(tokio::time::timeout(Duration::from_secs(10),task).await.unwrap().unwrap().is_err(),"finish must see the writer committed while it waited");
        assert_eq!(rows(&b,&prepare,"outputs").await,1);assert_eq!(rows(&b,&prepare,"receipts").await,1);
        sqlx::query("DELETE FROM placement_policies WHERE tenant_id=$1").bind(prepare.tenant_id.as_str()).execute(pool(&b)).await.unwrap();
        b.storage.conditional_update_claimed_instance_state(prepare.instance_id,prepare.claim_token,InstanceState::Running,InstanceState::Paused,None).await.unwrap();
    }
});

backend_test!(kinds = [postgres], async fn step_limit_has_priority_over_cooperative_yield(b) {
    let (prepare, finish) = commands(&b).await;
    let mut instance = b.storage.get_instance(prepare.instance_id).await.unwrap().unwrap();
    instance.context.runtime.total_steps_executed = 1;
    assert_eq!(b.storage.update_instance_context_cas_claimed(instance.id, &instance.context, instance.updated_at, prepare.claim_token).await.unwrap(), Some(true));
    let mut run = b.storage.begin_flat_run().await.unwrap().unwrap();
    assert!(matches!(run.prepare(&prepare).await.unwrap(), FlatPrepared::Ready(_)));
    let sequence = SequenceBuilder::new("higher").step("priority", "noop").build();
    b.storage.create_sequence(&sequence).await.unwrap();
    let mut higher = InstanceBuilder::for_sequence(&sequence).due_now().build();
    higher.priority = orch8_types::instance::Priority::Critical;
    higher.next_fire_at = Some(finish.now - chrono::Duration::seconds(1));
    b.storage.create_instance(&higher).await.unwrap();
    // Exercise the database command boundary with an independently supplied
    // execution ceiling. A requested yield must never mask an exceeded limit.
    let mut command = serde_json::to_value(&finish).unwrap();
    command["fingerprint"] = json!("limit-before-yield-fixture");
    command["max_steps"] = json!(1);
    command["output_encoding"] = serde_json::Value::Null;
    let result: serde_json::Value = sqlx::query_scalar("SELECT orch8_finish_flat_step($1)").bind(command).fetch_one(pool(&b)).await.unwrap();
    assert_eq!(result["total_steps"], 2);
    assert_eq!(result["yielded"], false, "the caller must still be able to fail its running claim for the limit");
    assert_eq!(b.storage.get_instance(prepare.instance_id).await.unwrap().unwrap().state, InstanceState::Running);
});
