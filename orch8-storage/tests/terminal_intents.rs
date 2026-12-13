use chrono::Utc;
use orch8_storage::{
    backend_test,
    testing::fixtures::{InstanceBuilder, SequenceBuilder},
};
use orch8_types::{
    instance::InstanceState,
    terminal::{TerminalDispatch, TerminalPolicy},
};

backend_test!(async fn every_terminal_path_captures_frozen_run_and_policies(b) {
    let seq = SequenceBuilder::new("terminal-matrix").build();
    b.storage.create_sequence(&seq).await.unwrap();
    for target in [InstanceState::Completed,InstanceState::Failed,InstanceState::Cancelled] {
        let mut instance = InstanceBuilder::for_sequence(&seq).state(InstanceState::Waiting).build();
        instance.context.runtime.run_id=Some(format!("original-{target}"));
        instance.context.data=serde_json::json!({"secret":"terminal-context"});
        b.storage.create_instance(&instance).await.unwrap();
        assert!(b.storage.conditional_update_instance_state(instance.id,InstanceState::Waiting,target,None).await.unwrap());
        let now=Utc::now();
        let claims=b.storage.claim_terminal_intents(now,now+chrono::Duration::minutes(5),64).await.unwrap();
        let mine:Vec<_>=claims.into_iter().filter(|c| c.instance_id==instance.id).collect();
        assert_eq!(mine.len(),3,"cleanup waits for compensation receipt");
        for claim in mine {
            assert_eq!(claim.snapshot.instance.context.data,instance.context.data,"encrypted snapshot decrypts through decorator");
            assert_eq!(claim.snapshot.instance.state,target);
            assert_eq!(claim.snapshot.sequence.as_ref().unwrap().id,seq.id);
            assert!(b.storage.settle_terminal_intent(&claim,false,None).await.unwrap());
        }
        let cleanup=b.storage.claim_terminal_intents(now,now+chrono::Duration::minutes(5),64).await.unwrap().into_iter().find(|c| c.instance_id==instance.id).unwrap();
        assert_eq!(cleanup.policy,TerminalPolicy::Cleanup);
        assert!(b.storage.settle_terminal_intent(&cleanup,false,None).await.unwrap());
        assert!(b.storage.claim_terminal_intents(now,now+chrono::Duration::minutes(5),64).await.unwrap().is_empty(),"acknowledged policy never repeats");
    }
});

backend_test!(async fn active_dispatch_fences_resume_and_reclaims_as_ambiguous_without_repeat(b) {
    let seq=SequenceBuilder::new("terminal-lease").build();
    b.storage.create_sequence(&seq).await.unwrap();
    let mut instance=InstanceBuilder::for_sequence(&seq).state(InstanceState::Waiting).build();
    instance.context.runtime.run_id=Some("run-one".into());
    b.storage.create_instance(&instance).await.unwrap();
    b.storage.conditional_update_instance_state(instance.id,InstanceState::Waiting,InstanceState::Cancelled,None).await.unwrap();
    let now=Utc::now();
    let claims=b.storage.claim_terminal_intents(now,now+chrono::Duration::minutes(5),64).await.unwrap();
    let original=claims.into_iter().find(|c| c.policy==TerminalPolicy::Compensation).unwrap();
    assert_eq!(b.storage.begin_terminal_dispatch(&original,"compensation:0").await.unwrap(),TerminalDispatch::Acquired);
    assert!(b.storage.conditional_update_instance_state(instance.id,InstanceState::Cancelled,InstanceState::Scheduled,None).await.is_err(),"active callback cannot race replacement run");
    let later=now+chrono::Duration::seconds(60);
    let replacement=b.storage.claim_terminal_intents(later,later+chrono::Duration::minutes(1),64).await.unwrap().into_iter().find(|c| c.policy==TerminalPolicy::Compensation).unwrap();
    assert!(!b.storage.complete_terminal_dispatch(&original,"compensation:0",None).await.unwrap(),"stale lease cannot acknowledge replacement claim");
    assert_eq!(b.storage.begin_terminal_dispatch(&replacement,"compensation:0").await.unwrap(),TerminalDispatch::Ambiguous,"crash after dispatch is never retried");
    assert_eq!(b.storage.begin_terminal_dispatch(&replacement,"compensation:1").await.unwrap(),TerminalDispatch::Acquired,"untouched remaining steps can continue");
    assert!(b.storage.complete_terminal_dispatch(&replacement,"compensation:1",None).await.unwrap());
    assert!(b.storage.settle_terminal_intent(&replacement,true,None).await.unwrap());
    assert!(b.storage.conditional_update_instance_state(instance.id,InstanceState::Cancelled,InstanceState::Scheduled,None).await.unwrap(),"settled callback releases bounded resume fence");
});

backend_test!(async fn pending_policy_does_not_block_resume_and_cannot_dispatch_into_new_run(b) {
    let seq=SequenceBuilder::new("terminal-replacement").build();
    b.storage.create_sequence(&seq).await.unwrap();
    let mut instance=InstanceBuilder::for_sequence(&seq).state(InstanceState::Waiting).build();
    instance.context.runtime.run_id=Some("old-run".into());
    b.storage.create_instance(&instance).await.unwrap();
    b.storage.conditional_update_instance_state(instance.id,InstanceState::Waiting,InstanceState::Cancelled,None).await.unwrap();
    let now=Utc::now();
    let old=b.storage.claim_terminal_intents(now,now+chrono::Duration::minutes(5),64).await.unwrap().into_iter().find(|c| c.policy==TerminalPolicy::Compensation).unwrap();
    assert!(b.storage.conditional_update_instance_state(instance.id,InstanceState::Cancelled,InstanceState::Scheduled,None).await.unwrap(),"pending lease is not an active callback fence");
    let mut next=instance.context.clone();next.runtime.run_id=Some("replacement-run".into());
    b.storage.update_instance_context(instance.id,&next).await.unwrap();
    assert!(b.storage.begin_terminal_dispatch(&old,"compensation:0").await.is_err());
    assert_eq!(old.snapshot.instance.context.runtime.run_id.as_deref(),Some("old-run"),"frozen terminal snapshot survives resume");
});

backend_test!(async fn frozen_terminal_snapshot_preserves_native_json_encoding_and_encryption(b) {
    let seq=SequenceBuilder::new("terminal-json").step("step","noop").build();
    b.storage.create_sequence(&seq).await.unwrap();
    let mut instance=InstanceBuilder::for_sequence(&seq).state(InstanceState::Waiting).build();
    instance.context.data=serde_json::json!({"nul":"x\0λ","float":1.0,"negative_zero":-0.0});
    instance.context.config=instance.context.data.clone();
    b.storage.create_instance(&instance).await.unwrap();
    let output=orch8_types::output::BlockOutput { id:uuid::Uuid::now_v7(),instance_id:instance.id,block_id:orch8_types::ids::BlockId::new("step"),output:instance.context.data.clone(),output_ref:None,output_size:42,attempt:0,created_at:Utc::now() };
    b.storage.save_block_output(&output).await.unwrap();
    b.storage.conditional_update_instance_state(instance.id,InstanceState::Waiting,InstanceState::Failed,None).await.unwrap();
    let now=Utc::now();
    let claim=b.storage.claim_terminal_intents(now,now+chrono::Duration::minutes(5),64).await.unwrap().into_iter().find(|claim|claim.policy==TerminalPolicy::Compensation).unwrap();
    assert_eq!(serde_json::to_string(&claim.snapshot.instance.context.data).unwrap(),serde_json::to_string(&instance.context.data).unwrap());
    assert_eq!(serde_json::to_string(&claim.snapshot.instance.context.config).unwrap(),serde_json::to_string(&instance.context.config).unwrap());
    assert_eq!(serde_json::to_string(&claim.snapshot.outputs[0].output).unwrap(),serde_json::to_string(&output.output).unwrap());
    assert_eq!(claim.snapshot.sequence.as_ref().unwrap().blocks.len(),1);
});

backend_test!(async fn terminal_webhook_enqueue_and_ack_commit_once(b) {
    let seq=SequenceBuilder::new("terminal-webhook").build();
    b.storage.create_sequence(&seq).await.unwrap();
    let instance=InstanceBuilder::for_sequence(&seq).state(InstanceState::Waiting).build();
    b.storage.create_instance(&instance).await.unwrap();
    b.storage.conditional_update_instance_state(instance.id,InstanceState::Waiting,InstanceState::Completed,None).await.unwrap();
    let now=Utc::now();
    let claim=b.storage.claim_terminal_intents(now,now+chrono::Duration::minutes(5),64).await.unwrap().into_iter().find(|c| c.policy==TerminalPolicy::Webhook).unwrap();
    let entry=orch8_types::webhook_outbox::WebhookOutboxEntry { id:uuid::Uuid::now_v7(),url:"https://webhook.example.test/terminal".into(),event_type:"instance.completed".into(),instance_id:Some(instance.id.into_uuid()),payload:serde_json::json!({"event_type":"instance.completed"}),attempts:0,last_error:None,created_at:now,delivery_id:Some(uuid::Uuid::now_v7()),status:orch8_types::webhook_outbox::WebhookOutboxStatus::Pending,next_attempt_at:None,claimed_at:None };
    assert!(b.storage.enqueue_terminal_webhooks(&claim,std::slice::from_ref(&entry)).await.unwrap());
    assert!(!b.storage.enqueue_terminal_webhooks(&claim,std::slice::from_ref(&entry)).await.unwrap(),"acknowledged intent cannot enqueue again");
    assert!(b.storage.get_webhook_outbox(entry.id).await.unwrap().is_some());
});

backend_test!(async fn pending_terminal_policies_retain_native_rows_and_artifacts_until_acknowledged(b) {
    let seq=SequenceBuilder::new("terminal-gc-retention").build();b.storage.create_sequence(&seq).await.unwrap();let instance=InstanceBuilder::for_sequence(&seq).state(InstanceState::Waiting).build();b.storage.create_instance(&instance).await.unwrap();
    let output = orch8_types::output::BlockOutput {
        id: uuid::Uuid::now_v7(), instance_id: instance.id, block_id: orch8_types::ids::BlockId::new("step"),
        output: serde_json::json!({"example":"evidence"}), output_ref: None, output_size: 22, attempt: 0, created_at: Utc::now(),
    };
    b.storage.save_block_output(&output).await.unwrap();
    b.storage.conditional_update_instance_state(instance.id,InstanceState::Waiting,InstanceState::Cancelled,None).await.unwrap();let cutoff=Utc::now()+chrono::Duration::hours(1);
    assert!(!async { b.storage.resources()?.list_artifact_gc_candidates(cutoff,100).await }.await.unwrap().contains(&instance.id));assert!(!async { b.storage.resources()?.list_instance_gc_candidates(cutoff,100).await }.await.unwrap().contains(&instance.id));assert_eq!(async { b.storage.resources()?.purge_terminal_instances(&[instance.id]).await }.await.unwrap(),0);assert!(b.storage.delete_sequence(seq.id).await.is_err());
    assert_eq!(b.raw.count("terminal_snapshot_outputs", "instance_id", &instance.id.to_string()).await, 1);
    let now=Utc::now();let leased=b.storage.claim_terminal_intents(now,now+chrono::Duration::minutes(5),64).await.unwrap();assert!(!leased.is_empty());assert_eq!(async { b.storage.resources()?.purge_terminal_instances(&[instance.id]).await }.await.unwrap(),0,"leased policy still requires its source row");
    for claim in leased {assert!(b.storage.settle_terminal_intent(&claim,false,None).await.unwrap());}orch8_storage::testing::fixtures::acknowledge_terminal_policies(b.storage.as_ref()).await;
    assert!(async { b.storage.resources()?.list_artifact_gc_candidates(cutoff,100).await }.await.unwrap().contains(&instance.id));assert!(async { b.storage.resources()?.list_instance_gc_candidates(cutoff,100).await }.await.unwrap().contains(&instance.id));assert_eq!(async { b.storage.resources()?.purge_terminal_instances(&[instance.id]).await }.await.unwrap(),1);assert!(b.storage.get_instance(instance.id).await.unwrap().is_none());
    let key = instance.id.to_string();
    for table in ["terminal_intents", "terminal_snapshots", "terminal_snapshot_outputs", "instance_events", "instance_tx_receipts"] {
        assert_eq!(b.raw.count(table, "instance_id", &key).await, 0, "{table}");
    }
    assert_eq!(b.raw.count("retired_instance_ids", "instance_id", &key).await, 1);
    assert!(b.storage.create_instance(&instance).await.is_err());

});

backend_test!(async fn terminal_payload_evidence_survives_live_rewrite_and_deletion(b) {
    use orch8_storage::terminal_externalized::hydrate_snapshot;
    use orch8_types::{ids::BlockId, output::BlockOutput};
    use serde_json::json;
    let seq=SequenceBuilder::new("terminal-externalized").build();
    b.storage.create_sequence(&seq).await.unwrap();
    let mut instance=InstanceBuilder::for_sequence(&seq).state(InstanceState::Waiting).build();
    let context_key=format!("{}:ctx:frozen",instance.id);
    let output_key=format!("{}:output:frozen",instance.id);
    let null_key=format!("{}:null:frozen",instance.id);
    instance.context.data=json!({
        "large":orch8_storage::externalizing::marker(&context_key),
        "nested":{"value":{"_externalized":"ref:v1","_ref":context_key}},
        "nullable":orch8_storage::externalizing::marker(&null_key),
    });
    b.storage.create_instance(&instance).await.unwrap();
    // Above the compression threshold, including a NUL exercises the PostgreSQL
    // codec without placing unsupported NUL bytes in JSONB.
    let original=json!({"secret":"FROZEN_EXTERNALIZED_CANARY", "large":"x".repeat(20_000), "nul":"a\u{0}b"});
    async { b.storage.resources()?.save_externalized_state(instance.id,&context_key,&original).await }.await.unwrap();
    async { b.storage.resources()?.save_externalized_state(instance.id,&null_key,&json!(null)).await }.await.unwrap();
    async { b.storage.resources()?.save_externalized_state(instance.id,&output_key,&json!({"result":"ORIGINAL_OUTPUT"})).await }.await.unwrap();
    let output=BlockOutput{id:uuid::Uuid::now_v7(),instance_id:instance.id,block_id:BlockId::new("work"),output:json!(null),output_ref:Some(output_key.clone()),output_size:0,attempt:0,created_at:Utc::now()};
    b.storage.save_block_output(&output).await.unwrap();
    assert!(b.storage.conditional_update_instance_state(instance.id,InstanceState::Waiting,InstanceState::Cancelled,None).await.unwrap());
    async { b.storage.resources()?.save_externalized_state(instance.id,&context_key,&json!({"secret":"REPLACEMENT"})).await }.await.unwrap();
    async { b.storage.resources()?.delete_externalized_state(&output_key).await }.await.unwrap();
    async { b.storage.resources()?.delete_externalized_state(&null_key).await }.await.unwrap();
    let mut changed=instance.context.clone();changed.data=json!({"large":"new-live-context"});
    b.storage.update_instance_context(instance.id,&changed).await.unwrap();
    let now=Utc::now();
    let claims=b.storage.claim_terminal_intents(now,now+chrono::Duration::minutes(5),64).await.unwrap();
    let compensation:Vec<_>=claims.into_iter().filter(|claim| claim.policy==TerminalPolicy::Compensation).collect();
    assert_eq!(compensation.len(),1);
    for claim in compensation {
        let mut frozen=claim.snapshot;
        hydrate_snapshot(&mut frozen).unwrap();
        assert_eq!(frozen.instance.context.data["large"],original);
        assert_eq!(frozen.instance.context.data["nested"]["value"],original);
        assert!(frozen.instance.context.data["nullable"].is_null());
        assert_eq!(frozen.outputs[0].output,json!({"result":"ORIGINAL_OUTPUT"}));
        assert!(frozen.outputs[0].output_ref.is_none());
        // Old snapshots have no recoverable proof: never fetch a replacement.
        let mut legacy=frozen.clone();
        legacy.instance.context.data=json!({"large":orch8_storage::externalizing::marker(&context_key)});
        legacy.externalized.clear();
        assert!(hydrate_snapshot(&mut legacy).is_err());
    }
    if b.name().starts_with("encrypted") {
        use orch8_storage::testing::backends::RawPool;
        let record:String=match &b.raw {
            RawPool::Sqlite(pool)=>sqlx::query_scalar("SELECT record FROM terminal_snapshots WHERE instance_id=?1").bind(instance.id.to_string()).fetch_one(pool).await.unwrap(),
            #[cfg(feature="postgres")]
            RawPool::Postgres(pool)=>sqlx::query_scalar("SELECT record::text FROM terminal_snapshots WHERE instance_id=$1").bind(instance.id.into_uuid()).fetch_one(pool).await.unwrap(),
        };
        assert!(!record.contains("FROZEN_EXTERNALIZED_CANARY"));
        assert!(!record.contains("ORIGINAL_OUTPUT"));
    }
});

backend_test!(async fn encrypted_terminal_preparation_isolates_corrupt_evidence_from_healthy_claims(b) {
    use orch8_storage::testing::backends::RawPool;
    use serde_json::json;
    if !b.kind.is_encrypted() { return; }
    let seq=SequenceBuilder::new("terminal-poison-isolation").build();b.storage.create_sequence(&seq).await.unwrap();
    let mut ids=Vec::new();
    for name in ["bad", "healthy"] {
        let mut instance=InstanceBuilder::for_sequence(&seq).state(InstanceState::Waiting).build();
        let key=format!("{}:{name}",instance.id);
        instance.context.data=json!({"value":orch8_storage::externalizing::marker(&key)});
        b.storage.create_instance(&instance).await.unwrap();
        async { b.storage.resources()?.save_externalized_state(instance.id,&key,&json!(name)).await }.await.unwrap();
        b.storage.update_instance_state(instance.id,InstanceState::Cancelled,None).await.unwrap();
        ids.push(instance.id);
    }
    match &b.raw {
        RawPool::Sqlite(pool)=>{sqlx::query("UPDATE terminal_snapshot_payloads SET compression='invalid-codec' WHERE instance_id=?1").bind(ids[0].to_string()).execute(pool).await.unwrap();},
        #[cfg(feature="postgres")]
        RawPool::Postgres(pool)=>{sqlx::query("UPDATE terminal_snapshot_payloads SET compression='invalid-codec' WHERE instance_id=$1").bind(ids[0].into_uuid()).execute(pool).await.unwrap();},
    }
    let now=Utc::now();
    let claims=b.storage.claim_terminal_intents(now,now+chrono::Duration::minutes(5),64).await.unwrap();
    assert_eq!(claims.len(),5,"only corrupt compensation is withheld from six initially eligible policies");
    for id in &ids {
        assert!(claims.iter().any(|claim|claim.instance_id==*id && claim.policy==TerminalPolicy::ParentWake));
        assert!(claims.iter().any(|claim|claim.instance_id==*id && claim.policy==TerminalPolicy::Webhook));
    }
    assert!(!claims.iter().any(|claim|claim.instance_id==ids[0] && claim.policy==TerminalPolicy::Compensation));
    let mut healthy=claims.iter().find(|claim|claim.instance_id==ids[1] && claim.policy==TerminalPolicy::Compensation).unwrap().snapshot.clone();
    orch8_storage::terminal_externalized::hydrate_snapshot(&mut healthy).unwrap();
    assert_eq!(healthy.instance.context.data["value"],"healthy");
    for claim in claims {assert!(b.storage.settle_terminal_intent(&claim,false,None).await.unwrap());}
    let cleanup=b.storage.claim_terminal_intents(now,now+chrono::Duration::minutes(5),64).await.unwrap();
    assert_eq!(cleanup.len(),1,"bad cleanup is quarantined independently, healthy cleanup is returned immediately");
    assert_eq!(cleanup[0].instance_id,ids[1]);assert_eq!(cleanup[0].policy,TerminalPolicy::Cleanup);
    assert!(b.storage.settle_terminal_intent(&cleanup[0],false,None).await.unwrap());
    assert!(b.storage.claim_terminal_intents(now,now+chrono::Duration::minutes(5),64).await.unwrap().is_empty(),"corrupt evidence does not repeatedly strand healthy work");
    let states:Vec<String>=match &b.raw {
        RawPool::Sqlite(pool)=>sqlx::query_scalar("SELECT status FROM terminal_intents WHERE instance_id=?1 AND policy IN ('compensation','cleanup')").bind(ids[0].to_string()).fetch_all(pool).await.unwrap(),
        #[cfg(feature="postgres")]
        RawPool::Postgres(pool)=>sqlx::query_scalar("SELECT status FROM terminal_intents WHERE instance_id=$1 AND policy IN ('compensation','cleanup')").bind(ids[0].into_uuid()).fetch_all(pool).await.unwrap(),
    };
    assert_eq!(states,vec!["ambiguous".to_owned(),"ambiguous".to_owned()],"permanent corruption must be durably quarantined, not merely held until lease expiry");
});

struct TransientTerminalVault(std::sync::atomic::AtomicBool);
#[async_trait::async_trait]
impl orch8_storage::encrypting::ExternalPayloadVault for TransientTerminalVault {
    async fn seal(
        &self,
        _instance: orch8_types::ids::InstanceId,
        key: &str,
        value: &serde_json::Value,
    ) -> Result<serde_json::Value, orch8_types::error::StorageError> {
        Ok(serde_json::json!({"_o8vault":{"key":key,"value":value}}))
    }
    async fn open(
        &self,
        _instance: orch8_types::ids::InstanceId,
        key: &str,
        reference: &serde_json::Value,
    ) -> Result<serde_json::Value, orch8_types::error::StorageError> {
        if key.ends_with(":bad") && self.0.swap(false, std::sync::atomic::Ordering::SeqCst) {
            return Err(orch8_types::error::StorageError::Backend(
                "injected temporary vault outage".into(),
            ));
        }
        assert_eq!(reference["_o8vault"]["key"], key);
        Ok(reference["_o8vault"]["value"].clone())
    }
}

backend_test!(async fn encrypted_terminal_vault_outage_defers_only_affected_claim_then_recovers(b) {
    use orch8_storage::{StorageBackend,encrypting::EncryptingStorage};
    use serde_json::json;
    // Wrap each native backend exactly once with a deterministic test vault.
    if b.kind.is_encrypted() { return; }
    let storage:std::sync::Arc<dyn StorageBackend>=std::sync::Arc::new(EncryptingStorage::new(b.storage.clone(),orch8_types::encryption::FieldEncryptor::from_hex_key(&"11".repeat(32)).unwrap())
        .with_vault(std::sync::Arc::new(TransientTerminalVault(std::sync::atomic::AtomicBool::new(true)))));
    let seq=SequenceBuilder::new("terminal-vault-isolation").build();storage.create_sequence(&seq).await.unwrap();
    let mut ids=Vec::new();
    for name in ["bad","healthy"] {
        let mut instance=InstanceBuilder::for_sequence(&seq).state(InstanceState::Waiting).build();
        let key=format!("{}:{name}",instance.id);instance.context.data=json!({"value":orch8_storage::externalizing::marker(&key)});
        storage.create_instance(&instance).await.unwrap();async { storage.resources()?.save_externalized_state(instance.id,&key,&json!(name)).await }.await.unwrap();
        storage.update_instance_state(instance.id,InstanceState::Cancelled,None).await.unwrap();ids.push(instance.id);
    }
    let now=Utc::now();let until=now+chrono::Duration::minutes(5);
    let claims=storage.claim_terminal_intents(now,until,64).await.unwrap();assert_eq!(claims.len(),5);
    assert!(claims.iter().any(|claim|claim.instance_id==ids[0] && claim.policy==TerminalPolicy::ParentWake));
    assert!(claims.iter().any(|claim|claim.instance_id==ids[1] && claim.policy==TerminalPolicy::Compensation));
    for claim in claims {assert!(storage.settle_terminal_intent(&claim,false,None).await.unwrap());}
    let immediate=storage.claim_terminal_intents(now,until,64).await.unwrap();
    assert_eq!(immediate.len(),1);assert_eq!(immediate[0].instance_id,ids[1]);assert_eq!(immediate[0].policy,TerminalPolicy::Cleanup);
    assert!(storage.settle_terminal_intent(&immediate[0],false,None).await.unwrap());
    let retry=now+chrono::Duration::seconds(31);
    let recovered=storage.claim_terminal_intents(retry,retry+chrono::Duration::minutes(5),64).await.unwrap();
    assert_eq!(recovered.len(),1);assert_eq!(recovered[0].instance_id,ids[0]);assert_eq!(recovered[0].policy,TerminalPolicy::Compensation);
    let mut snapshot=recovered[0].snapshot.clone();orch8_storage::terminal_externalized::hydrate_snapshot(&mut snapshot).unwrap();assert_eq!(snapshot.instance.context.data["value"],"bad");
    assert!(storage.settle_terminal_intent(&recovered[0],false,None).await.unwrap());
    let cleanup=storage.claim_terminal_intents(retry,retry+chrono::Duration::minutes(5),64).await.unwrap();assert_eq!(cleanup.len(),1);assert_eq!(cleanup[0].instance_id,ids[0]);assert_eq!(cleanup[0].policy,TerminalPolicy::Cleanup);
});

backend_test!(async fn stale_webhook_generation_cannot_enqueue_after_retermination(b) {
    let seq=SequenceBuilder::new("terminal-stale-webhook").build();
    b.storage.create_sequence(&seq).await.unwrap();
    let mut instance=InstanceBuilder::for_sequence(&seq).state(InstanceState::Waiting).build();
    instance.context.runtime.run_id=Some("same-run-id".into());
    b.storage.create_instance(&instance).await.unwrap();
    b.storage.conditional_update_instance_state(instance.id,InstanceState::Waiting,InstanceState::Completed,None).await.unwrap();
    let now=Utc::now(); let until=now+chrono::Duration::minutes(5);
    let old=b.storage.claim_terminal_intents(now,until,64).await.unwrap().into_iter().find(|claim|claim.policy==TerminalPolicy::Webhook).unwrap();
    assert!(b.storage.conditional_update_instance_state(instance.id,InstanceState::Completed,InstanceState::Scheduled,None).await.unwrap());
    assert!(b.storage.conditional_update_instance_state(instance.id,InstanceState::Scheduled,InstanceState::Completed,None).await.unwrap());
    let current=b.storage.claim_terminal_intents(now,until,64).await.unwrap().into_iter().find(|claim|claim.policy==TerminalPolicy::Webhook && claim.transition_version>old.transition_version).unwrap();
    // Same state and run ID deliberately isolate the generation fence.
    assert_eq!(old.snapshot.instance.context.runtime.run_id,current.snapshot.instance.context.runtime.run_id);
    assert!(!b.storage.terminal_claim_is_current(&old).await.unwrap());
    let entry=orch8_types::webhook_outbox::WebhookOutboxEntry { id:uuid::Uuid::now_v7(),url:"https://webhook.example.test/current".into(),event_type:"instance.completed".into(),instance_id:Some(instance.id.into_uuid()),payload:serde_json::json!({"generation":current.transition_version}),attempts:0,last_error:None,created_at:now,delivery_id:Some(uuid::Uuid::now_v7()),status:orch8_types::webhook_outbox::WebhookOutboxStatus::Pending,next_attempt_at:None,claimed_at:None };
    assert!(!b.storage.enqueue_terminal_webhooks(&old,std::slice::from_ref(&entry)).await.unwrap());
    assert!(b.storage.get_webhook_outbox(entry.id).await.unwrap().is_none());
    assert!(b.storage.terminal_claim_is_current(&current).await.unwrap());
    assert!(b.storage.enqueue_terminal_webhooks(&current,std::slice::from_ref(&entry)).await.unwrap());
    assert!(b.storage.get_webhook_outbox(entry.id).await.unwrap().is_some());
});

backend_test!(async fn terminal_evidence_is_multirow_and_only_referenced_callback_payloads_are_loaded(b) {
    use orch8_storage::testing::backends::RawPool;
    use orch8_types::{ids::BlockId, output::BlockOutput};
    use serde_json::json;
    let seq=SequenceBuilder::new("terminal-evidence-rows").build();b.storage.create_sequence(&seq).await.unwrap();
    let mut instance=InstanceBuilder::for_sequence(&seq).state(InstanceState::Waiting).build();
    let needed=format!("{}:needed",instance.id);instance.context.data=json!({"needed":orch8_storage::externalizing::marker(&needed)});
    b.storage.create_instance(&instance).await.unwrap();
    async {b.storage.resources()?.save_externalized_state(instance.id,&needed,&json!({"frozen":"selected"})).await}.await.unwrap();
    for index in 0..24 {
        let key=format!("{}:unreferenced:{index}",instance.id);
        async {b.storage.resources()?.save_externalized_state(instance.id,&key,&json!({"unused":"x".repeat(32_768)})).await}.await.unwrap();
        let output=BlockOutput{id:uuid::Uuid::now_v7(),instance_id:instance.id,block_id:BlockId::new(format!("step-{index}")),output:json!({"large":"y".repeat(16_384)}),output_ref:None,output_size:16_384,attempt:0,created_at:Utc::now()};
        b.storage.save_block_output(&output).await.unwrap();
    }
    assert!(b.storage.conditional_update_instance_state(instance.id,InstanceState::Waiting,InstanceState::Cancelled,None).await.unwrap());
    let (header_bytes,payloads,outputs):(i64,i64,i64)=match &b.raw {
        RawPool::Sqlite(pool)=>sqlx::query_as("SELECT length(record),(SELECT count(*) FROM terminal_snapshot_payloads p WHERE p.instance_id=s.instance_id),(SELECT count(*) FROM terminal_snapshot_outputs o WHERE o.instance_id=s.instance_id) FROM terminal_snapshots s WHERE instance_id=?1").bind(instance.id.to_string()).fetch_one(pool).await.unwrap(),
        #[cfg(feature="postgres")]
        RawPool::Postgres(pool)=>sqlx::query_as("SELECT octet_length(record::text)::bigint,(SELECT count(*) FROM terminal_snapshot_payloads p WHERE p.instance_id=s.instance_id),(SELECT count(*) FROM terminal_snapshot_outputs o WHERE o.instance_id=s.instance_id) FROM terminal_snapshots s WHERE instance_id=$1").bind(instance.id.into_uuid()).fetch_one(pool).await.unwrap(),
    };
    assert!(header_bytes<32_768,"terminal mutation never aggregates the retained payload/output rows");assert_eq!(payloads,25);assert_eq!(outputs,24);
    // Poison only unrelated frozen rows. Exact-reference loading must never open them.
    match &b.raw {
        RawPool::Sqlite(pool)=>{sqlx::query("UPDATE terminal_snapshot_payloads SET compression='unrelated-poison' WHERE instance_id=?1 AND ref_key<>?2").bind(instance.id.to_string()).bind(&needed).execute(pool).await.unwrap();},
        #[cfg(feature="postgres")]
        RawPool::Postgres(pool)=>{sqlx::query("UPDATE terminal_snapshot_payloads SET compression='unrelated-poison' WHERE instance_id=$1 AND ref_key<>$2").bind(instance.id.into_uuid()).bind(&needed).execute(pool).await.unwrap();},
    }
    let now=Utc::now();let claims=b.storage.claim_terminal_intents(now,now+chrono::Duration::minutes(5),64).await.unwrap();assert_eq!(claims.len(),3);
    for claim in &claims {
        assert!(claim.snapshot.evidence_rows);
        if matches!(claim.policy,TerminalPolicy::ParentWake|TerminalPolicy::Webhook) {
            assert!(claim.snapshot.outputs.is_empty());assert!(claim.snapshot.externalized.is_empty());assert!(claim.snapshot.tree.is_empty());
        } else {
            assert_eq!(claim.snapshot.externalized.len(),1);assert_eq!(claim.snapshot.externalized[0].ref_key,needed);assert_eq!(claim.snapshot.outputs.len(),24);
            let mut snapshot=claim.snapshot.clone();orch8_storage::terminal_externalized::hydrate_snapshot(&mut snapshot).unwrap();assert_eq!(snapshot.instance.context.data["needed"],json!({"frozen":"selected"}));
        }
    }
});

backend_test!(async fn terminal_dispatch_rejects_historical_native_authority_but_allows_archival_settlement(b) {
    use orch8_storage::testing::backends::RawPool;
    let seq=SequenceBuilder::new("terminal-historical-authority").build();b.storage.create_sequence(&seq).await.unwrap();
    let instance=InstanceBuilder::for_sequence(&seq).state(InstanceState::Waiting).build();b.storage.create_instance(&instance).await.unwrap();
    b.storage.conditional_update_instance_state(instance.id,InstanceState::Waiting,InstanceState::Cancelled,None).await.unwrap();
    let now=Utc::now();let claims=b.storage.claim_terminal_intents(now,now+chrono::Duration::minutes(5),64).await.unwrap();
    let webhook=claims.iter().find(|claim|claim.policy==TerminalPolicy::Webhook).unwrap();
    let callback=claims.iter().find(|claim|claim.policy==TerminalPolicy::Compensation).unwrap();
    let migration=uuid::Uuid::now_v7();
    match &b.raw {
        RawPool::Sqlite(pool)=>{sqlx::query("INSERT INTO readonly_instance_history(instance_id,migration_id) VALUES(?1,?2)").bind(instance.id.to_string()).bind(migration.to_string()).execute(pool).await.unwrap();},
        #[cfg(feature="postgres")]
        RawPool::Postgres(pool)=>{sqlx::query("INSERT INTO readonly_instance_history(instance_id,migration_id) VALUES($1,$2)").bind(instance.id.into_uuid()).bind(migration).execute(pool).await.unwrap();},
    }
    assert!(!b.storage.terminal_claim_is_current(callback).await.unwrap());
    assert!(b.storage.begin_terminal_dispatch(callback,"forbidden-history-callback").await.is_err());
    assert!(!b.storage.enqueue_terminal_webhooks(webhook,&[]).await.unwrap(),"historical generation cannot authorize even an empty webhook acknowledgement");
    assert!(b.storage.settle_terminal_intent(webhook,true,None).await.unwrap(),"pure archival reconciliation remains available");
    assert!(b.storage.settle_terminal_intent(callback,true,None).await.unwrap());
});

backend_test!(async fn terminal_dispatch_rejects_transferring_continuity_owner(b) {
    use orch8_types::continuity::{ContinuityExecution,ContinuityId,ExecutionEpoch,OwnershipState,RuntimeId};
    let seq=SequenceBuilder::new("terminal-owner-transfer").build();b.storage.create_sequence(&seq).await.unwrap();
    let instance=InstanceBuilder::for_sequence(&seq).state(InstanceState::Waiting).build();b.storage.create_instance(&instance).await.unwrap();
    b.storage.conditional_update_instance_state(instance.id,InstanceState::Waiting,InstanceState::Cancelled,None).await.unwrap();
    let now=Utc::now();let claims=b.storage.claim_terminal_intents(now,now+chrono::Duration::minutes(5),64).await.unwrap();
    let webhook=claims.iter().find(|claim|claim.policy==TerminalPolicy::Webhook).unwrap();let callback=claims.iter().find(|claim|claim.policy==TerminalPolicy::Compensation).unwrap();
    let owner=ContinuityExecution{continuity_id:ContinuityId::new(),tenant_id:instance.tenant_id.clone(),current_instance_id:instance.id,owner_runtime_id:RuntimeId::new(),epoch:ExecutionEpoch::initial(),state:OwnershipState::Transferring,updated_at:now};
    async {b.storage.continuity()?.create_continuity_execution(&owner).await}.await.unwrap();
    assert!(!b.storage.terminal_claim_is_current(callback).await.unwrap());assert!(b.storage.begin_terminal_dispatch(callback,"forbidden-transferred-callback").await.is_err());assert!(!b.storage.enqueue_terminal_webhooks(webhook,&[]).await.unwrap());
    assert!(b.storage.settle_terminal_intent(callback,true,None).await.unwrap());
});

#[tokio::test]
async fn sqlite_version_99_reopen_installs_multirow_evidence_and_replaces_old_capture() {
    use orch8_storage::{InstanceStore, SequenceStore, sqlite::SqliteStorage};
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("existing-99.db");
    let path = path.to_str().unwrap();
    let storage = SqliteStorage::file(path).await.unwrap();
    let sequence = SequenceBuilder::new("terminal-existing-99").build();
    storage.create_sequence(&sequence).await.unwrap();
    let instance = InstanceBuilder::for_sequence(&sequence)
        .state(InstanceState::Waiting)
        .build();
    storage.create_instance(&instance).await.unwrap();
    storage.close().await;
    restore_version_99_terminal_capture(path).await;
    let upgraded = SqliteStorage::file(path).await.unwrap();
    let latest: i64 = sqlx::query_scalar("SELECT max(version) FROM schema_versions")
        .fetch_one(upgraded.pool())
        .await
        .unwrap();
    assert!(latest >= 100);
    assert!(
        upgraded
            .conditional_update_instance_state(
                instance.id,
                InstanceState::Waiting,
                InstanceState::Cancelled,
                None
            )
            .await
            .unwrap()
    );
    let now = Utc::now();
    let claims = upgraded
        .claim_terminal_intents(now, now + chrono::Duration::minutes(5), 64)
        .await
        .unwrap();
    assert_eq!(claims.len(), 3);
    assert!(claims.iter().all(|claim| claim.snapshot.evidence_rows));
    upgraded.close().await;
}

async fn restore_version_99_terminal_capture(path: &str) {
    use sqlx::Connection as _;
    let mut raw = sqlx::SqliteConnection::connect(&format!("sqlite://{path}"))
        .await
        .unwrap();
    let mut tx = raw.begin().await.unwrap();
    let installed: String = sqlx::query_scalar(
        "SELECT sql FROM main.sqlite_master WHERE type='trigger' AND name='capture_terminal_intents'",
    ).fetch_one(&mut *tx).await.unwrap();
    // A pre-100 database has the old header format and no multirow stores.
    // This fixture has no outputs/payloads yet, so the empty legacy arrays are
    // the exact retained view. Do not leave references to absent new tables.
    let legacy = installed
        .lines()
        .filter(|line| {
            !line
                .trim_start()
                .starts_with("INSERT INTO terminal_snapshot_")
        })
        .collect::<Vec<_>>()
        .join("\n")
        .replace("'evidence_rows',json('true'),", "");
    sqlx::query("DROP TRIGGER main.capture_terminal_intents")
        .execute(&mut *tx)
        .await
        .unwrap();
    let absent: i64 = sqlx::query_scalar("SELECT count(*) FROM main.sqlite_master WHERE type='trigger' AND name='capture_terminal_intents'")
        .fetch_one(&mut *tx).await.unwrap();
    assert_eq!(
        absent, 0,
        "fixture must remove the new trigger before installing the legacy one"
    );
    for statement in [
        "DROP TABLE main.terminal_snapshot_payloads",
        "DROP TABLE main.terminal_snapshot_kv",
        "DROP TABLE main.terminal_snapshot_tree",
        "DROP TABLE main.terminal_snapshot_outputs",
        "DELETE FROM schema_versions WHERE version>=100",
        "INSERT OR IGNORE INTO schema_versions(version) VALUES(99)",
    ] {
        sqlx::query(sqlx::AssertSqlSafe(statement))
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    sqlx::raw_sql(sqlx::AssertSqlSafe(legacy))
        .execute(&mut *tx)
        .await
        .unwrap();
    let version: i64 = sqlx::query_scalar("SELECT max(version) FROM schema_versions")
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    let tables: i64 = sqlx::query_scalar("SELECT count(*) FROM main.sqlite_master WHERE type='table' AND name IN ('terminal_snapshot_payloads','terminal_snapshot_kv','terminal_snapshot_tree','terminal_snapshot_outputs')")
        .fetch_one(&mut *tx).await.unwrap();
    assert_eq!(version, 99);
    assert_eq!(tables, 0);
    tx.commit().await.unwrap();
    raw.close().await.unwrap();
}

backend_test!(async fn ambiguous_terminal_work_survives_retention(b) {
    let seq = SequenceBuilder::new("ambiguous-retention").build();
    b.storage.create_sequence(&seq).await.unwrap();
    let instance = InstanceBuilder::for_sequence(&seq).state(InstanceState::Waiting).build();
    b.storage.create_instance(&instance).await.unwrap();
    b.storage.conditional_update_instance_state(instance.id, InstanceState::Waiting, InstanceState::Completed,None).await.unwrap();
    let key = instance.id.to_string();
    b.raw.set_text("terminal_intents","status","instance_id",&key,"ambiguous").await;
    assert_eq!(b.storage.resources().unwrap().purge_terminal_instances(&[instance.id]).await.unwrap(),0);
    assert_eq!(b.raw.count("terminal_snapshots","instance_id",&key).await,1);
});
