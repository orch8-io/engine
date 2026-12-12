//! HTTP recovery never retires a local source or accepts unauthenticated backups.
use chrono::{Duration, Utc};
use orch8_api::test_harness::spawn_test_server_on;
use orch8_storage::{
    StorageBackend,
    testing::fixtures::{InstanceBuilder, SequenceBuilder},
};
use orch8_types::{
    checkpoint::Checkpoint,
    continuity::{
        CapsuleId, ContinuityExecution, ContinuityId, ExecutionEpoch, ExecutionHandoff, HandoffId,
        HandoffState, OwnershipState, RuntimeId,
    },
    continuity_advanced::{
        LiveMigrationPlan, LiveMigrationRecord, LiveMigrationState, MigrationDisposition,
        MigrationPlanId, StateTransform,
    },
    execution::{BlockType, ExecutionNode, NodeState},
    ids::{BlockId, ExecutionNodeId, InstanceId},
    instance::InstanceState,
    sequence::{BlockDefinition, SequenceDefinition},
    signal::{Signal, SignalType},
};
use reqwest::StatusCode;
use serde_json::json;

async fn fixture(storage: &dyn StorageBackend) -> (LiveMigrationRecord, ContinuityExecution) {
    fixture_shape(storage, false, false).await
}

fn recovery_sequences(branching: bool, moved: bool) -> (SequenceDefinition, SequenceDefinition) {
    let mut source = SequenceBuilder::new("local-http")
        .step("gate", "human_review")
        .build();
    if branching {
        let gate = source.blocks.remove(0);
        let other = SequenceBuilder::new("local-http")
            .step("other", "noop")
            .build()
            .blocks
            .remove(0);
        source.blocks.push(BlockDefinition::Parallel(Box::new(
            orch8_types::sequence::ParallelDef {
                id: BlockId::new("fanout"),
                branches: vec![vec![gate], vec![other]],
            },
        )));
    }
    let mut target = source.clone();
    target.id = orch8_types::ids::SequenceId::new();
    target.version = 2;
    if moved && let BlockDefinition::Parallel(parallel) = &mut target.blocks[0] {
        parallel.branches.reverse();
    }
    (source, target)
}

async fn seed_recovery_nodes(storage: &dyn StorageBackend, instance: InstanceId, branching: bool) {
    let parent = ExecutionNodeId::new();
    let mut nodes = vec![(
        "gate",
        BlockType::Step,
        branching.then_some(parent),
        branching.then_some(0),
        NodeState::Waiting,
    )];
    if branching {
        nodes.insert(
            0,
            (
                "fanout",
                BlockType::Parallel,
                None,
                None,
                NodeState::Running,
            ),
        );
        nodes.push((
            "other",
            BlockType::Step,
            Some(parent),
            Some(1),
            NodeState::Pending,
        ));
    }
    for (block, block_type, parent_id, branch_index, state) in nodes {
        storage
            .create_execution_node(&ExecutionNode {
                id: if block == "fanout" {
                    parent
                } else {
                    ExecutionNodeId::new()
                },
                instance_id: instance,
                block_id: BlockId::new(block),
                parent_id,
                block_type,
                branch_index,
                state,
                started_at: Some(Utc::now()),
                completed_at: None,
            })
            .await
            .unwrap();
    }
}

async fn fixture_shape(
    storage: &dyn StorageBackend,
    branching: bool,
    moved: bool,
) -> (LiveMigrationRecord, ContinuityExecution) {
    let (source, target) = recovery_sequences(branching, moved);
    storage.create_sequence(&source).await.unwrap();
    storage.create_sequence(&target).await.unwrap();
    let mut instance = InstanceBuilder::for_sequence(&source)
        .state(InstanceState::Waiting)
        .data(json!({"version":"old","secret":"private-local-recovery"}))
        .build();
    instance.context.runtime.current_step = Some(BlockId::new("gate"));
    instance.next_fire_at = Some(Utc::now() + Duration::hours(2));
    storage.create_instance(&instance).await.unwrap();
    seed_recovery_nodes(storage, instance.id, branching).await;
    storage
        .enqueue_signal(&Signal {
            id: uuid::Uuid::new_v4(),
            instance_id: instance.id,
            signal_type: SignalType::Custom("queued-input".into()),
            payload: json!({"preserve":true}),
            delivered: false,
            created_at: Utc::now(),
            delivered_at: None,
        })
        .await
        .unwrap();
    let instance = storage.get_instance(instance.id).await.unwrap().unwrap();
    let owner = ContinuityExecution {
        continuity_id: ContinuityId::new(),
        tenant_id: instance.tenant_id.clone(),
        current_instance_id: instance.id,
        owner_runtime_id: RuntimeId::new(),
        epoch: ExecutionEpoch::initial(),
        state: OwnershipState::Owned,
        updated_at: Utc::now(),
    };
    async {
        storage
            .continuity()?
            .create_continuity_execution(&owner)
            .await
    }
    .await
    .unwrap();
    async { storage.resources()?.save_checkpoint(&Checkpoint {id:uuid::Uuid::new_v4(),instance_id:instance.id,checkpoint_data:json!({"context_snapshot":instance.context.data,"replacement":{"version":"new","secret":"private-local-recovery"}}),created_at:Utc::now()}).await }.await.unwrap();
    let checkpoint = async {
        storage
            .resources()?
            .get_latest_checkpoint(instance.id)
            .await
    }
    .await
    .unwrap()
    .unwrap();
    let record = LiveMigrationRecord {
        plan: LiveMigrationPlan {
            id: MigrationPlanId::new(),
            tenant_id: instance.tenant_id.clone(),
            continuity_id: owner.continuity_id,
            from_sequence_id: source.id,
            from_version: source.version,
            to_sequence_id: target.id,
            to_version: 2,
            disposition: MigrationDisposition::Automatic,
            transforms: vec![StateTransform {
                version: 1,
                from_path: "replacement".into(),
                to_path: "context_snapshot".into(),
                transform: "copy".into(),
            }],
            finding_codes: vec![],
            rollback_capsule_required: true,
            created_at: Utc::now(),
        },
        expected_epoch: owner.epoch,
        source_checkpoint: checkpoint,
        source_context: serde_json::to_value(&instance.context).unwrap(),
        source_state: instance.state,
        rollback_capsule: None,
        state: LiveMigrationState::Planned,
        applied_epoch: None,
        rollback_expires_at: Utc::now() + Duration::hours(1),
        applied_at: None,
        rolled_back_at: None,
    };
    async { storage.continuity()?.save_live_migration(&record).await }
        .await
        .unwrap();
    (record, owner)
}
fn url(base: &str, id: MigrationPlanId, action: &str) -> String {
    format!("{base}/continuity/migrations/{id}/{action}")
}
async fn apply(
    client: &reqwest::Client,
    base: &str,
    record: &LiveMigrationRecord,
) -> LiveMigrationRecord {
    let response = client
        .post(url(base, record.plan.id, "apply"))
        .json(&json!({"tenant_id":record.plan.tenant_id,"approved":true}))
        .send()
        .await
        .unwrap();
    let status = response.status();
    let body = response.text().await.unwrap();
    assert_eq!(status, StatusCode::OK, "{body}");
    serde_json::from_str(&body).unwrap()
}

orch8_storage::backend_test!(artifacts = true, async fn signed_local_recovery_restores_timer_and_keeps_nodes_and_inputs(b) {
    let storage=b.storage.clone();let (record,owner)=fixture(storage.as_ref()).await;
    let before=storage.get_instance(owner.current_instance_id).await.unwrap().unwrap();let nodes=storage.get_execution_tree(before.id).await.unwrap();
    let server=spawn_test_server_on(storage.clone(),None).await;let base=server.v1_url();let client=reqwest::Client::new();
    let applied=apply(&client,&base,&record).await;
    assert_eq!(applied.state,LiveMigrationState::Applied);
    let current=async { storage.continuity()?.get_continuity_execution(&owner.tenant_id,owner.continuity_id).await }.await.unwrap().unwrap();
    assert_eq!(current.state,OwnershipState::Owned);assert_eq!(current.current_instance_id,before.id);assert_eq!(current.epoch,owner.epoch.checked_next().unwrap());
    assert!(!async { storage.continuity()?.is_physical_instance_retired(before.id).await }.await.unwrap());assert_eq!(b.raw.count("capsule_source_cuts","source_instance_id",&before.id.to_string()).await,0);
    let paused=storage.get_instance(before.id).await.unwrap().unwrap();assert_eq!(paused.state,InstanceState::Paused);assert!(paused.next_fire_at.is_none());assert_eq!(paused.context.data["version"],"new");
    let backup=applied.rollback_capsule.as_ref().unwrap();let bytes=async { storage.resources()?.get_artifact(&backup.payload_artifact.key).await }.await.unwrap().unwrap();let envelope:serde_json::Value=serde_json::from_slice(&bytes).unwrap();
    assert_eq!(envelope["manifest"]["identity"]["purpose"],"orch8.local-migration-recovery/v1");
    assert!(!std::str::from_utf8(&bytes).unwrap().contains("private-local-recovery"));
    assert!(serde_json::from_slice::<orch8_publisher::capsule::SignedCapsuleManifest>(&bytes).is_err(),"local recovery cannot be a portable ownership grant");
    assert_eq!(storage.get_execution_tree(before.id).await.unwrap()[0].id,nodes[0].id);
    assert_eq!(storage.get_pending_signals(before.id).await.unwrap().len(),1);
    let response=client.post(url(&base,record.plan.id,"rollback")).json(&json!({"tenant_id":owner.tenant_id})).send().await.unwrap();let status=response.status();let body=response.text().await.unwrap();assert_eq!(status,StatusCode::OK,"{body}");
    let restored=storage.get_instance(before.id).await.unwrap().unwrap();assert_eq!(restored.state,InstanceState::Waiting);assert_eq!(restored.next_fire_at,before.next_fire_at);assert_eq!(restored.context.data,before.context.data);assert_eq!(restored.sequence_id,before.sequence_id);
    assert_eq!(storage.get_execution_tree(before.id).await.unwrap()[0].id,nodes[0].id);assert_eq!(storage.get_pending_signals(before.id).await.unwrap().len(),1);
});

orch8_storage::backend_test!(artifacts = true, async fn local_apply_rejects_changed_planning_context_without_transfer_side_effects(b) {
    let storage=b.storage.clone();let (record,owner)=fixture(storage.as_ref()).await;
    let mut changed=storage.get_instance(owner.current_instance_id).await.unwrap().unwrap().context;changed.data["version"]=json!("newer-owner-data");storage.update_instance_context(owner.current_instance_id,&changed).await.unwrap();
    let server=spawn_test_server_on(storage.clone(),None).await;let response=reqwest::Client::new().post(url(&server.v1_url(),record.plan.id,"apply")).json(&json!({"tenant_id":owner.tenant_id,"approved":true})).send().await.unwrap();
    assert_eq!(response.status(),StatusCode::CONFLICT);assert_eq!(storage.get_instance(owner.current_instance_id).await.unwrap().unwrap().context.data,changed.data);
    assert_eq!(async { storage.continuity()?.get_continuity_execution(&owner.tenant_id,owner.continuity_id).await }.await.unwrap().unwrap().epoch,owner.epoch);assert!(!async { storage.continuity()?.is_physical_instance_retired(owner.current_instance_id).await }.await.unwrap());
});

orch8_storage::backend_test!(artifacts = true, async fn local_rollback_rejects_newer_paused_target_context(b) {
    let storage=b.storage.clone();let (record,owner)=fixture(storage.as_ref()).await;let server=spawn_test_server_on(storage.clone(),None).await;let base=server.v1_url();let client=reqwest::Client::new();let applied=apply(&client,&base,&record).await;
    let mut changed=storage.get_instance(owner.current_instance_id).await.unwrap().unwrap().context;changed.data["after_apply"]=json!("retain me");storage.update_instance_context(owner.current_instance_id,&changed).await.unwrap();
    let response=client.post(url(&base,record.plan.id,"rollback")).json(&json!({"tenant_id":owner.tenant_id})).send().await.unwrap();assert_eq!(response.status(),StatusCode::CONFLICT);
    assert_eq!(storage.get_instance(owner.current_instance_id).await.unwrap().unwrap().context.data,changed.data);assert_eq!(async { storage.continuity()?.get_live_migration(&owner.tenant_id,record.plan.id).await }.await.unwrap().unwrap().state,LiveMigrationState::Applied);assert_eq!(async { storage.continuity()?.get_continuity_execution(&owner.tenant_id,owner.continuity_id).await }.await.unwrap().unwrap().epoch,applied.applied_epoch.unwrap());
});

orch8_storage::backend_test!(artifacts = true, async fn local_rollback_does_not_trust_modified_signature_metadata(b) {
    let storage=b.storage.clone();let (record,owner)=fixture(storage.as_ref()).await;let server=spawn_test_server_on(storage.clone(),None).await;let base=server.v1_url();let client=reqwest::Client::new();let applied=apply(&client,&base,&record).await;
    let mut forged=applied.clone();forged.rollback_capsule.as_mut().unwrap().signature="A".repeat(88);assert!(async { storage.continuity()?.cas_live_migration(&owner.tenant_id,&applied,&forged).await }.await.unwrap());
    let response=client.post(url(&base,record.plan.id,"rollback")).json(&json!({"tenant_id":owner.tenant_id})).send().await.unwrap();assert_eq!(response.status(),StatusCode::CONFLICT);
    assert_eq!(storage.get_instance(owner.current_instance_id).await.unwrap().unwrap().sequence_id,record.plan.to_sequence_id);
    assert_eq!(async { storage.continuity()?.get_continuity_execution(&owner.tenant_id,owner.continuity_id).await }.await.unwrap().unwrap().epoch,applied.applied_epoch.unwrap());
});

orch8_storage::backend_test!(artifacts = true, async fn local_migration_refuses_rebinding_retained_nodes_to_different_branches(b) {
    let storage=b.storage.clone();let(record,owner)=fixture_shape(storage.as_ref(),true,true).await;
    let before=storage.get_execution_tree(owner.current_instance_id).await.unwrap();
    let server=spawn_test_server_on(storage.clone(),None).await;
    let response=reqwest::Client::new().post(url(&server.v1_url(),record.plan.id,"apply")).json(&json!({"tenant_id":owner.tenant_id,"approved":true})).send().await.unwrap();
    let status=response.status();let body=response.text().await.unwrap();assert_eq!(status,StatusCode::CONFLICT,"{body}");assert!(body.contains("branch"),"{body}");
    assert_eq!(async { storage.continuity()?.get_continuity_execution(&owner.tenant_id,owner.continuity_id).await }.await.unwrap().unwrap(),owner);
    assert_eq!(async { storage.continuity()?.get_live_migration(&owner.tenant_id,record.plan.id).await }.await.unwrap().unwrap().state,LiveMigrationState::Planned);
    assert_eq!(serde_json::to_value(storage.get_execution_tree(owner.current_instance_id).await.unwrap()).unwrap(),serde_json::to_value(before).unwrap());
    assert_eq!(storage.get_pending_signals(owner.current_instance_id).await.unwrap().len(),1);
    assert!(!async { storage.continuity()?.is_physical_instance_retired(owner.current_instance_id).await }.await.unwrap());
});

orch8_storage::backend_test!(artifacts = true, async fn local_migration_keeps_compatible_parallel_wait_nodes_and_can_roll_back(b) {
    let storage=b.storage.clone();let(record,owner)=fixture_shape(storage.as_ref(),true,false).await;
    let before=storage.get_execution_tree(owner.current_instance_id).await.unwrap();let original=serde_json::to_value(&before).unwrap();
    let server=spawn_test_server_on(storage.clone(),None).await;let client=reqwest::Client::new();let base=server.v1_url();
    apply(&client,&base,&record).await;
    assert_eq!(serde_json::to_value(storage.get_execution_tree(owner.current_instance_id).await.unwrap()).unwrap(),original);
    let response=client.post(url(&base,record.plan.id,"rollback")).json(&json!({"tenant_id":owner.tenant_id})).send().await.unwrap();let status=response.status();let body=response.text().await.unwrap();assert_eq!(status,StatusCode::OK,"{body}");
    assert_eq!(serde_json::to_value(storage.get_execution_tree(owner.current_instance_id).await.unwrap()).unwrap(),original);
    assert_eq!(storage.get_pending_signals(owner.current_instance_id).await.unwrap().len(),1);
});

orch8_storage::backend_test!(artifacts = true, async fn migration_planning_reports_retained_graph_incompatibility(b) {
    let storage=b.storage.clone();let server=spawn_test_server_on(storage.clone(),None).await;let client=reqwest::Client::new();
    for moved in [false,true] {
        let(record,owner)=fixture_shape(storage.as_ref(),true,moved).await;
        let response=client.post(format!("{}/continuity/migrations/plan",server.v1_url())).json(&json!({"tenant_id":owner.tenant_id,"continuity_id":owner.continuity_id,"to_sequence_id":record.plan.to_sequence_id,"to_version":2})).send().await.unwrap();
        let status=response.status();let body=response.text().await.unwrap();assert_eq!(status,StatusCode::OK,"{body}");
        let plan:LiveMigrationPlan=serde_json::from_str(&body).unwrap();
        assert_eq!(plan.finding_codes.iter().any(|c|c=="INCOMPATIBLE:EXECUTION_GRAPH"),moved,"{body}");
        if moved {assert_eq!(plan.disposition,MigrationDisposition::Incompatible);}
        assert_eq!(async { storage.continuity()?.get_continuity_execution(&owner.tenant_id,owner.continuity_id).await }.await.unwrap().unwrap(),owner,"planning must not change authority");
    }
});

orch8_storage::backend_test!(artifacts = true, async fn saved_handoff_history_pages_scoped_summaries(b) {
    let storage = b.storage.clone();
    let (_, owner) = fixture(storage.as_ref()).await;
    let (_, other) = fixture(storage.as_ref()).await;
    let handoff = ExecutionHandoff {
        id: HandoffId::new(),
        continuity_id: owner.continuity_id,
        tenant_id: owner.tenant_id.clone(),
        source_runtime_id: owner.owner_runtime_id,
        destination_runtime_id: RuntimeId::new(),
        expected_epoch: owner.epoch,
        state: HandoffState::Requested,
        capsule_id: None,
        placement_decision_id: None,
        preview_sha256: "a".repeat(64),
        version: 0,
        failure_code: None,
        created_at: owner.updated_at,
        updated_at: owner.updated_at,
    };
    // Equal creation times exercise the ID tie-break even when an older
    // handoff changed state after the newer handoff was created.
    let older = ExecutionHandoff {
        id: HandoffId::from_uuid(uuid::Uuid::nil()),
        state: HandoffState::Failed,
        failure_code: Some("private fixture failure".into()),
        updated_at: handoff.updated_at + Duration::seconds(1),
        ..handoff.clone()
    };
    let foreign = ExecutionHandoff {
        id: HandoffId::new(), continuity_id: other.continuity_id, ..handoff.clone()
    };
    for record in [&handoff, &older, &foreign] {
        async { storage.continuity()?.create_handoff(record).await }.await.unwrap();
    }
    let server = spawn_test_server_on(storage, None).await;
    let url = format!("{}/continuity/executions/{}/handoffs", server.v1_url(), owner.continuity_id);
    let client = reqwest::Client::new();
    let tenant = owner.tenant_id.as_str();
    let first = client.get(&url).query(&[("tenant_id", tenant), ("limit", "1")])
        .send().await.unwrap().error_for_status().unwrap();
    let first: serde_json::Value = serde_json::from_str(&first.text().await.unwrap()).unwrap();
    assert_eq!(first["tenant_id"], tenant);
    assert_eq!(first["continuity_id"], owner.continuity_id.to_string());
    let rows = first["handoffs"].as_array().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["id"], handoff.id.to_string());
    assert_eq!(rows[0]["destination_runtime_id"], handoff.destination_runtime_id.to_string());
    assert_eq!(rows[0].as_object().unwrap().len(), 8);
    assert_eq!(first["next_before"], handoff.id.to_string());
    let second = client.get(&url)
        .query(&[("tenant_id", tenant), ("before", first["next_before"].as_str().unwrap())])
        .send().await.unwrap().error_for_status().unwrap();
    let second: serde_json::Value = serde_json::from_str(&second.text().await.unwrap()).unwrap();
    assert_eq!(second["handoffs"].as_array().unwrap().len(), 1);
    assert_eq!(second["handoffs"][0]["id"], older.id.to_string());
    assert_eq!(second["handoffs"][0]["state"], "failed");
    assert!(second["next_before"].is_null());
    for query in [
        [("tenant_id", tenant), ("before", &foreign.id.to_string())],
        [("tenant_id", "other-tenant"), ("before", &handoff.id.to_string())],
    ] {
        let rejected = client.get(&url).query(&query).send().await.unwrap();
        assert_eq!(rejected.status(), StatusCode::NOT_FOUND);
    }
});

orch8_storage::backend_test!(artifacts = true, async fn saved_migration_history_pages_scoped_summaries(b) {
    let storage = b.storage.clone();
    let (record, owner) = fixture(storage.as_ref()).await;
    let mut older = record.clone();
    older.plan.id = MigrationPlanId::from_uuid(uuid::Uuid::nil());
    // An equal timestamp exercises the UUID tie-break under both storage backends.
    async { storage.continuity()?.save_live_migration(&older).await }.await.unwrap();
    let server = spawn_test_server_on(storage, None).await;
    let endpoint = format!(
        "{}/continuity/executions/{}/migrations",
        server.v1_url(), owner.continuity_id,
    );
    let client = reqwest::Client::new();
    let tenant = owner.tenant_id.as_str();
    let response = client.get(&endpoint).query(&[("tenant_id", tenant), ("limit", "1")])
        .send().await.unwrap().error_for_status().unwrap();
    let first: serde_json::Value = serde_json::from_str(&response.text().await.unwrap()).unwrap();
    assert_eq!(first["tenant_id"], tenant);
    assert_eq!(first["continuity_id"], owner.continuity_id.to_string());
    assert_eq!(first["plans"].as_array().unwrap().len(), 1);
    assert_eq!(first["plans"][0]["id"], record.plan.id.to_string());
    assert_eq!(first["plans"][0]["state"], "planned");
    assert_eq!(first["next_before"], record.plan.id.to_string());
    let row = first["plans"][0].as_object().unwrap();
    assert_eq!(row.len(), 11);
    for private in ["source_context", "source_checkpoint", "transforms", "rollback_capsule"] {
        assert!(!row.contains_key(private));
    }
    let cursor = first["next_before"].as_str().unwrap();
    let response = client.get(&endpoint).query(&[("tenant_id", tenant), ("limit", "1"), ("before", cursor)])
        .send().await.unwrap().error_for_status().unwrap();
    let second: serde_json::Value = serde_json::from_str(&response.text().await.unwrap()).unwrap();
    assert_eq!(second["plans"].as_array().unwrap().len(), 1);
    assert_eq!(second["plans"][0]["id"], older.plan.id.to_string());
    assert!(second["next_before"].is_null());
    let foreign = client.get(&endpoint).query(&[("tenant_id", "another-tenant")])
        .send().await.unwrap();
    assert_eq!(foreign.status(), StatusCode::NOT_FOUND);
});

orch8_storage::backend_test!(artifacts = true, async fn recorded_residency_survives_concurrent_retry_and_scoped_lookup(b) {
    let storage = b.storage.clone();
    let (_, owner) = fixture(storage.as_ref()).await;
    let server = spawn_test_server_on(storage.clone(), None).await;
    let id = uuid::Uuid::new_v4();
    let endpoint = format!("{}/continuity/executions/{}/residency-evaluations/{id}", server.v1_url(), owner.continuity_id);
    let client = reqwest::Client::new();
    let destination = RuntimeId::new();
    let mut input = json!({
        "tenant_id": owner.tenant_id,
        "expected_owner_runtime_id": owner.owner_runtime_id,
        "expected_epoch": owner.epoch,
        "destination_runtime_id": destination,
        "classification": "restricted",
        "operation": "backup_export",
        "allowed_regions": ["region-a"]
    });
    let (left, right) = tokio::join!(
        client.put(&endpoint).json(&input).send(),
        client.put(&endpoint).json(&input).send(),
    );
    let body = async |response: reqwest::Response| {
        serde_json::from_str::<serde_json::Value>(&response.error_for_status().unwrap().text().await.unwrap()).unwrap()
    };
    let left = body(left.unwrap()).await;
    assert_eq!(left, body(right.unwrap()).await);
    assert_eq!(left["id"], id.to_string());
    assert_eq!(left["residency_evaluation"]["evidence"]["outcome"], "fail");
    assert_eq!(left["residency_evaluation"]["allowed_regions"], json!(["region-a"]));
    let scope = [("tenant_id", owner.tenant_id.as_str())];
    assert_eq!(left, body(client.get(&endpoint).query(&scope).send().await.unwrap()).await);
    let chain = async { storage.continuity()?.list_provenance(&owner.tenant_id, owner.continuity_id, 10).await }.await.unwrap();
    assert_eq!(chain.len(), 1);
    assert_eq!(chain[0].id, id);
    assert_eq!(client.get(&endpoint).query(&[("tenant_id", "foreign")]).send().await.unwrap().status(), StatusCode::NOT_FOUND);
    input["operation"] = json!("logging");
    assert_eq!(client.put(&endpoint).json(&input).send().await.unwrap().status(), StatusCode::CONFLICT);
    input["expected_owner_runtime_id"] = json!(RuntimeId::new());
    let new_id = uuid::Uuid::new_v4();
    let new_endpoint = endpoint.replace(&id.to_string(), &new_id.to_string());
    assert_eq!(client.put(&new_endpoint).json(&input).send().await.unwrap().status(), StatusCode::CONFLICT);
    assert_eq!(client.get(&new_endpoint).query(&scope).send().await.unwrap().status(), StatusCode::NOT_FOUND);
});

orch8_storage::backend_test!(artifacts = true, async fn residency_history_pages_typed_summaries_only(b) {
    let storage = b.storage.clone();
    let (_, owner) = fixture(storage.as_ref()).await;
    let server = spawn_test_server_on(storage.clone(), None).await;
    let endpoint = format!("{}/continuity/executions/{}/residency-evaluations", server.v1_url(), owner.continuity_id);
    let client = reqwest::Client::new();
    let tenant = owner.tenant_id.as_str();
    let scope = [("tenant_id", tenant), ("limit", "1")];
    let body = async |response: reqwest::Response| {
        serde_json::from_str::<serde_json::Value>(&response.error_for_status().unwrap().text().await.unwrap()).unwrap()
    };
    let empty = body(client.get(&endpoint).query(&scope).send().await.unwrap()).await;
    assert_eq!(empty["evaluations"], json!([]));
    assert!(empty["next_before"].is_null());

    let old = uuid::Uuid::from_u128(1).to_string();
    let newer = uuid::Uuid::from_u128(2).to_string();
    let mut input = json!({
        "tenant_id": tenant, "expected_owner_runtime_id": owner.owner_runtime_id,
        "expected_epoch": owner.epoch, "destination_runtime_id": RuntimeId::new(),
        "classification": "restricted", "operation": "backup_export", "allowed_regions": ["test-region"]
    });
    for id in [&old, &newer] {
        let response = client.put(format!("{endpoint}/{id}")).json(&input).send().await.unwrap();
        assert_eq!(response.status(), StatusCode::OK, "{}", response.text().await.unwrap());
        input["operation"] = json!("logging");
    }
    input["continuity_id"] = json!(owner.continuity_id);
    let legacy = client.post(format!("{}/continuity/residency/evaluate", server.v1_url()))
        .json(&input).send().await.unwrap();
    assert_eq!(legacy.status(), StatusCode::OK);
    let chain = async { storage.continuity()?.list_provenance(&owner.tenant_id, owner.continuity_id, 10).await }.await.unwrap();
    assert_eq!(chain.len(), 3);

    let first = body(client.get(&endpoint).query(&scope).send().await.unwrap()).await;
    assert_eq!(first["next_before"], newer);
    assert_eq!(first["evaluations"][0]["id"], newer);
    assert_eq!(first["evaluations"][0]["operation"], "logging");
    assert_eq!(first["evaluations"][0]["outcome"], "fail");
    assert_eq!(first["evaluations"][0].as_object().unwrap().len(), 9);
    let second = body(client.get(&endpoint).query(&scope).query(&[("before", &newer)])
        .send().await.unwrap()).await;
    assert_eq!(second["evaluations"][0]["id"], old);
    assert!(second["next_before"].is_null());
    let foreign = client.get(&endpoint).query(&[("tenant_id", "foreign")]).send().await.unwrap();
    assert_eq!(foreign.status(), StatusCode::NOT_FOUND);
    let excluded = body(client.get(&endpoint).query(&scope).query(&[("before", chain[2].id.to_string())])
        .send().await.unwrap()).await;
    assert_eq!(excluded["evaluations"], json!([]));
});

orch8_storage::backend_test!(artifacts = true, async fn reads_only_the_exact_committed_capsule_attachment(b) {
    let storage = b.storage.clone();
    let (_, owner) = fixture(storage.as_ref()).await;
    let capsule = CapsuleId::new();
    let destination = InstanceId::new();
    let mut handoff = ExecutionHandoff {
        id: HandoffId::new(),
        continuity_id: owner.continuity_id,
        tenant_id: owner.tenant_id.clone(),
        source_runtime_id: owner.owner_runtime_id,
        destination_runtime_id: RuntimeId::new(),
        expected_epoch: owner.epoch,
        state: HandoffState::Quiescing,
        capsule_id: Some(capsule),
        placement_decision_id: None,
        preview_sha256: "a".repeat(64),
        version: 1,
        failure_code: None,
        created_at: Utc::now(),
        updated_at: Utc::now(),
    };
    async { storage.continuity()?.create_handoff(&handoff).await }.await.unwrap();
    async { storage.continuity()?.record_external_capsule_import(
        &owner.tenant_id, capsule, handoff.destination_runtime_id, destination, Utc::now(),
    ).await }.await.unwrap();
    let server = spawn_test_server_on(storage.clone(), None).await;
    let client = reqwest::Client::new();
    let url = format!("{}/continuity/handoffs/{}/attach-device-capsule", server.v1_url(), handoff.id);
    let read = async |tenant: &str, capsule_id: CapsuleId, destination_id: InstanceId| {
        client.get(&url).query(&[
            ("tenant_id", tenant.to_owned()),
            ("capsule_id", capsule_id.to_string()),
            ("destination_instance_id", destination_id.to_string()),
        ]).send().await.unwrap()
    };
    let tenant = owner.tenant_id.as_str();
    assert_eq!(read(tenant, capsule, destination).await.status(), StatusCode::NOT_FOUND);
    handoff.state = HandoffState::Exported;
    handoff.version = 2;
    assert!(async { storage.continuity()?.cas_handoff(&owner.tenant_id, handoff.id, HandoffState::Quiescing, 1, &handoff).await }.await.unwrap());
    for (tenant, capsule, destination) in [
        ("foreign", capsule, destination),
        (tenant, CapsuleId::new(), destination),
        (tenant, capsule, InstanceId::new()),
    ] {
        assert_eq!(read(tenant, capsule, destination).await.status(), StatusCode::NOT_FOUND);
    }

    let observed = read(tenant, capsule, destination).await.error_for_status().unwrap();
    let observed: serde_json::Value = observed.json().await.unwrap();
    assert_eq!(observed, json!({"handoff": handoff, "destination_instance_id": destination}));
    assert_eq!(async { storage.continuity()?.get_handoff(&owner.tenant_id, handoff.id).await }.await.unwrap().unwrap(), handoff);
    assert_eq!(async { storage.continuity()?.get_continuity_execution(&owner.tenant_id, owner.continuity_id).await }.await.unwrap().unwrap(), owner);
});

orch8_storage::backend_test!(artifacts = true, async fn staged_import_preview_and_receipt_match_exact_batch(b) {
    use orch8_types::plugin::WasmArtifactDigest;

    let storage = b.storage.clone();
    let server = spawn_test_server_on(storage.clone(), None).await;
    let client = reqwest::Client::new();
    let sequence = SequenceBuilder::new("staged-preview").step("work", "noop").build();
    let mut instance = InstanceBuilder::for_sequence(&sequence).state(InstanceState::Running).build();
    instance.context.data = json!({"private": "preview-must-not-return-context"});
    let owner = ContinuityExecution {
        continuity_id: ContinuityId::new(),
        current_instance_id: instance.id,
        owner_runtime_id: RuntimeId::new(),
        tenant_id: instance.tenant_id.clone(),
        epoch: ExecutionEpoch::initial(),
        state: OwnershipState::Transferring,
        updated_at: instance.updated_at,
    };
    let migration_id = uuid::Uuid::new_v4();
    let batch = json!({
        "migration_id": migration_id,
        "source_engine_id": "fixture",
        "sequences": [sequence],
        "instances": [{"instance": instance, "continuity": owner}],
    });
    let stage = async |value: &serde_json::Value| {
        let bytes = serde_json::to_vec(value).unwrap();
        let digest = WasmArtifactDigest::for_bytes(&bytes);
        let base = format!("{}/migrations/uploads/v1/{}", server.v1_url(), digest.as_str());
        let length = bytes.len();
        let response = client.put(format!("{base}/chunks/0"))
            .query(&[("tenant_id", instance.tenant_id.as_str())])
            .body(bytes).send().await.unwrap();
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        (base, length, digest)
    };
    let (base, length, digest) = stage(&batch).await;
    let read = async |path: String, tenant: &str, length: usize| {
        client.get(path).query(&[("tenant_id", tenant.to_owned()), ("length", length.to_string())])
            .send().await.unwrap()
    };
    let url = format!("{base}/preview");
    let tenant = instance.tenant_id.as_str();
    let first = read(url.clone(), tenant, length).await.error_for_status().unwrap();
    let body: serde_json::Value = first.json().await.unwrap();
    assert_eq!(body, json!({
        "tenant_id": tenant, "digest": digest.as_str(), "length": length,
        "migration_id": migration_id, "source_engine_id": "fixture",
        "target_runtime_id": orch8_types::migration::target_runtime_id(migration_id),
        "sequence_ids": [sequence.id],
        "instances": [{"instance_id": instance.id, "continuity_id": owner.continuity_id,
            "sequence_id": sequence.id, "target_epoch": owner.epoch.checked_next().unwrap().get(),
            "target_state": "scheduled"}],
    }));
    assert_eq!(read(url, "foreign", length).await.status(), StatusCode::CONFLICT);
    assert_eq!(read(format!("{base}/verify"), tenant, length).await.status(), StatusCode::NO_CONTENT);
    assert!(storage.get_instance(instance.id).await.unwrap().is_none());
    assert!(storage.get_sequence(sequence.id).await.unwrap().is_none());
    assert!(async { storage.continuity()?.get_continuity_execution(&owner.tenant_id, owner.continuity_id).await }.await.unwrap().is_none());

    let mut foreign = batch.clone();
    foreign["instances"][0]["instance"]["tenant_id"] = json!("foreign");
    let (base, length, _) = stage(&foreign).await;
    assert_eq!(read(format!("{base}/preview"), tenant, length).await.status(), StatusCode::FORBIDDEN);

    let mut duplicate = batch.clone();
    let first = duplicate["instances"][0].clone();
    duplicate["instances"].as_array_mut().unwrap().push(first);
    let (base, length, _) = stage(&duplicate).await;
    assert_eq!(read(format!("{base}/preview"), tenant, length).await.status(), StatusCode::BAD_REQUEST);

    let (base, length, digest) = stage(&batch).await;
    let receipt_url = format!("{base}/receipt");
    assert_eq!(read(receipt_url.clone(), tenant, length).await.status(), StatusCode::NOT_FOUND);
    let commit = async || {
        client.post(format!("{base}/commit")).json(&json!({"tenant_id": tenant, "length": length}))
            .send().await.unwrap().error_for_status().unwrap().json::<serde_json::Value>().await.unwrap()
    };
    let completed = commit().await;
    let recorded = read(receipt_url.clone(), tenant, length).await.error_for_status().unwrap();
    let receipt: serde_json::Value = recorded.json().await.unwrap();
    assert_eq!(receipt["result"], completed);
    assert_eq!(receipt["tenant_id"], tenant);
    assert_eq!(receipt["digest"], digest.as_str());
    assert_eq!(receipt["length"], length);
    assert_eq!(receipt["result"]["instances"][0]["status"], "imported");
    assert_eq!(read(format!("{base}/verify"), tenant, length).await.status(), StatusCode::NOT_FOUND);
    assert_eq!(read(receipt_url.clone(), "foreign", length).await.status(), StatusCode::NOT_FOUND);
    assert_eq!(read(receipt_url.clone(), tenant, length + 1).await.status(), StatusCode::NOT_FOUND);

    stage(&batch).await;
    assert_eq!(commit().await["instances"][0]["status"], "already_present");
    let replay: serde_json::Value = read(receipt_url, tenant, length).await.error_for_status().unwrap().json().await.unwrap();
    assert_eq!(replay, receipt);
});
