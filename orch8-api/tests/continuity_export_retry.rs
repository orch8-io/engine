//! Real HTTP retries must preserve a sealed source cut after ambiguous I/O.
use base64::Engine as _;
use chrono::{Duration, Utc};
use orch8_api::test_harness::spawn_test_server_on;
use orch8_storage::{
    StorageBackend,
    artifacts::ObjectArtifactStore,
    sqlite::SqliteStorage,
    testing::{
        faulty::FaultStorage,
        fixtures::{InstanceBuilder, SequenceBuilder},
    },
};
use orch8_types::{
    checkpoint::Checkpoint,
    continuity::{
        CapsuleRequirements, ContinuityExecution, ContinuityId, ExecutionEpoch, ExecutionHandoff,
        HandoffId, HandoffState, OwnershipState, PlacementDecision, PlacementDecisionId,
        RuntimeCapabilities, RuntimeId,
    },
    error::StorageError,
    instance::InstanceState,
};
use reqwest::StatusCode;
use serde_json::json;
use std::sync::Arc;

#[allow(clippy::too_many_lines)] // one black-box scenario asserts the full durable retry boundary
async fn interrupted_export_retries(method: &'static str, ambiguous: bool) {
    let storage: Arc<dyn StorageBackend> = Arc::new(
        SqliteStorage::in_memory()
            .await
            .unwrap()
            .with_artifact_store(Arc::new(ObjectArtifactStore::memory())),
    );
    let sequence = SequenceBuilder::new("http-export-retry")
        .step("done", "noop")
        .build();
    storage.create_sequence(&sequence).await.unwrap();
    let instance = InstanceBuilder::for_sequence(&sequence)
        .state(InstanceState::Paused)
        .build();
    storage.create_instance(&instance).await.unwrap();
    async {
        storage
            .resources()?
            .save_checkpoint(&Checkpoint {
                id: uuid::Uuid::now_v7(),
                instance_id: instance.id,
                checkpoint_data: json!({"completed_blocks":[]}),
                created_at: Utc::now(),
            })
            .await
    }
    .await
    .unwrap();
    let now = Utc::now();
    let execution = ContinuityExecution {
        continuity_id: ContinuityId::new(),
        tenant_id: instance.tenant_id.clone(),
        current_instance_id: instance.id,
        owner_runtime_id: RuntimeId::new(),
        epoch: ExecutionEpoch::initial(),
        state: OwnershipState::Owned,
        updated_at: now,
    };
    async {
        storage
            .continuity()?
            .create_continuity_execution(&execution)
            .await
    }
    .await
    .unwrap();
    let destination = RuntimeId::new();
    for runtime in [execution.owner_runtime_id, destination] {
        let capabilities: RuntimeCapabilities = serde_json::from_value(json!({
            "runtime_id":runtime, "kind":"server", "trust":"registered",
            "observed_at":now, "expires_at":now + Duration::hours(1)
        }))
        .unwrap();
        async {
            storage
                .continuity()?
                .upsert_runtime_capabilities(&instance.tenant_id, &capabilities)
                .await
        }
        .await
        .unwrap();
    }
    let placement = PlacementDecision {
        id: PlacementDecisionId::new(),
        tenant_id: instance.tenant_id.clone(),
        continuity_id: execution.continuity_id,
        epoch: execution.epoch,
        selected_runtime_id: Some(destination),
        requirements: serde_json::from_value::<CapsuleRequirements>(json!({
            "runtime_kinds": ["server"]
        }))
        .unwrap(),
        policy: None,
        classification: orch8_types::continuity::DataClassification::default(),
        policy_version: None,
        candidates: vec![],
        created_at: now,
    };
    async {
        storage
            .continuity()?
            .save_placement_decision(&placement)
            .await
    }
    .await
    .unwrap();
    let handoff = ExecutionHandoff {
        id: HandoffId::new(),
        continuity_id: execution.continuity_id,
        tenant_id: instance.tenant_id.clone(),
        source_runtime_id: execution.owner_runtime_id,
        destination_runtime_id: destination,
        expected_epoch: execution.epoch,
        state: HandoffState::Requested,
        capsule_id: None,
        placement_decision_id: Some(placement.id),
        preview_sha256: "a".repeat(64),
        version: 0,
        failure_code: None,
        created_at: now,
        updated_at: now,
    };
    async { storage.continuity()?.create_handoff(&handoff).await }
        .await
        .unwrap();
    let (wrapped, faults) = FaultStorage::wrap(storage.clone());
    if ambiguous {
        faults
            .on(method)
            .times(1)
            .fail_after_commit(StorageError::Connection("lost acknowledgement".into()));
    } else {
        faults.on(method).times(1).fail_transient();
    }
    let server = spawn_test_server_on(wrapped, None).await;
    let client = reqwest::Client::new();
    let url = format!(
        "{}/api/v1/continuity/handoffs/{}/export",
        server.base_url, handoff.id
    );
    let stored_url = format!(
        "{}/api/v1/continuity/handoffs/{}",
        server.base_url, handoff.id
    );
    let ordinary: serde_json::Value = client
        .get(&stored_url)
        .query(&[("tenant_id", instance.tenant_id.as_str())])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ordinary, serde_json::to_value(&handoff).unwrap());
    let stored: serde_json::Value = client
        .get(&stored_url)
        .query(&[
            ("tenant_id", instance.tenant_id.as_str()),
            ("include_export_requirements", "true"),
        ])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        stored["export_requirements"],
        json!({"placement_decision_id": placement.id, "requirements": placement.requirements})
    );
    let foreign = client
        .get(&stored_url)
        .query(&[
            ("tenant_id", "other"),
            ("include_export_requirements", "true"),
        ])
        .send()
        .await
        .unwrap();
    assert_eq!(foreign.status(), StatusCode::NOT_FOUND);
    let transfer_key = base64::engine::general_purpose::STANDARD.encode([22_u8; 32]);
    let body = json!({
        "tenant_id": instance.tenant_id,
        "expires_in_seconds": 300,
        "requirements": placement.requirements,
        "payload_key_base64": transfer_key
    });
    let interrupted = client.post(&url).json(&body).send().await.unwrap();
    assert!(!interrupted.status().is_success(), "fault was not observed");
    assert_eq!(faults.injected(method), 1);
    let owner = async {
        storage
            .continuity()?
            .get_continuity_execution(&instance.tenant_id, execution.continuity_id)
            .await
    }
    .await
    .unwrap()
    .unwrap();
    assert_eq!(owner.state, OwnershipState::Transferring);
    let stored = async {
        storage
            .continuity()?
            .get_handoff(&instance.tenant_id, handoff.id)
            .await
    }
    .await
    .unwrap()
    .unwrap();
    assert!(
        matches!(
            stored.state,
            HandoffState::Quiescing | HandoffState::Exported
        ),
        "{stored:?}"
    );
    let retry = client.post(&url).json(&body).send().await.unwrap();
    let status = retry.status();
    let response: serde_json::Value = retry.json().await.unwrap();
    assert_eq!(status, StatusCode::OK, "{response}");
    assert_eq!(response["handoff"]["state"], "exported");
    let recover = || {
        client.get(&stored_url).query(&[
            ("tenant_id", instance.tenant_id.as_str()),
            ("include_export_bundle", "true"),
        ])
    };
    let recovery = recover()
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<serde_json::Value>()
        .await
        .unwrap();
    assert_eq!(
        recovery["export_bundle"],
        json!({"capsule": response["capsule"], "payload_base64": response["payload_base64"]})
    );
    assert_eq!(recovery["version"], response["handoff"]["version"]);
    let unauthorized = client
        .get(&stored_url)
        .query(&[("tenant_id", "other"), ("include_export_bundle", "true")])
        .send()
        .await
        .unwrap();
    assert_eq!(unauthorized.status(), StatusCode::NOT_FOUND);
    let replay = client.post(&url).json(&body).send().await.unwrap();
    assert_eq!(replay.status(), StatusCode::OK);
    assert_eq!(replay.json::<serde_json::Value>().await.unwrap(), response);
    assert_eq!(
        storage
            .get_instance(instance.id)
            .await
            .unwrap()
            .unwrap()
            .state,
        InstanceState::Paused
    );
    let provenance = async {
        storage
            .continuity()?
            .list_provenance(&instance.tenant_id, execution.continuity_id, 100)
            .await
    }
    .await
    .unwrap();
    assert_eq!(
        provenance.len(),
        1,
        "one durable export boundary must survive lost commit acknowledgement"
    );
    assert_eq!(provenance[0].kind, "capsule_exported");
    let crypto = orch8_api::ContinuityCrypto::from_master_key(&"11".repeat(32)).unwrap();
    let trusted = std::collections::BTreeMap::from([(
        crypto.signing_key_id,
        base64::engine::general_purpose::STANDARD
            .encode(crypto.signing_key.verifying_key().as_bytes()),
    )]);
    assert!(provenance[0].signature.is_some());
    assert!(
        orch8_engine::continuity::verify_provenance_chain_with_keys(
            &provenance,
            Some(&provenance[0].entry_sha256),
            &trusted
        )
        .valid
    );

    assert!(
        orch8_engine::continuity::verify_provenance_chain(
            &provenance,
            Some(&provenance[0].entry_sha256)
        )
        .valid
    );
    // Retries cannot extend the expiry fixed by the first durable cut.
    let extended = client
        .post(&url)
        .json(&json!({
            "tenant_id": instance.tenant_id,
            "expires_in_seconds": 600,
            "requirements": placement.requirements,
            "payload_key_base64": transfer_key
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(extended.status(), StatusCode::OK);
    assert_eq!(
        extended.json::<serde_json::Value>().await.unwrap(),
        response
    );
    // Replacing the transfer key cannot produce a different transport for this cut.
    let changed = client
        .post(&url)
        .json(&json!({
            "tenant_id": instance.tenant_id,
            "payload_key_base64": "IiIiIiIiIiIiIiIiIiIiIiIiIiIiIiIiIiIiIiIiIiI=",
            "requirements": placement.requirements
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(changed.status(), StatusCode::CONFLICT);
    // A retry cannot revive a transfer whose coordinator epoch has advanced.
    let mut advanced = owner.clone();
    advanced.epoch = owner.epoch.checked_next().unwrap();
    advanced.owner_runtime_id = destination;
    advanced.state = OwnershipState::Owned;
    // A transferred run continues under a fresh physical ID. Even a newer
    // coordinator epoch cannot revive the sealed source's physical identity.
    assert!(
        !async {
            storage
                .continuity()?
                .cas_continuity_owner(
                    &instance.tenant_id,
                    owner.continuity_id,
                    owner.epoch,
                    owner.owner_runtime_id,
                    &advanced,
                )
                .await
        }
        .await
        .unwrap()
    );
    let mut destination_instance = instance.clone();
    destination_instance.id = orch8_types::ids::InstanceId::new();
    storage
        .create_instance(&destination_instance)
        .await
        .unwrap();
    advanced.current_instance_id = destination_instance.id;
    assert!(
        async {
            storage
                .continuity()?
                .cas_continuity_owner(
                    &instance.tenant_id,
                    owner.continuity_id,
                    owner.epoch,
                    owner.owner_runtime_id,
                    &advanced,
                )
                .await
        }
        .await
        .unwrap()
    );
    let stale_bundle = recover().send().await.unwrap();
    assert_eq!(stale_bundle.status(), StatusCode::CONFLICT);
    let stale = client.post(&url).json(&body).send().await.unwrap();
    assert_eq!(stale.status(), StatusCode::CONFLICT);
}

#[tokio::test]
async fn upload_acknowledgement_loss_retries_the_same_capsule() {
    interrupted_export_retries("put_artifact_with_id", true).await;
}
#[tokio::test]
async fn payload_read_failure_keeps_handoff_retryable() {
    interrupted_export_retries("get_artifact", false).await;
}
#[tokio::test]
async fn handoff_commit_acknowledgement_loss_returns_the_same_response() {
    interrupted_export_retries("commit_handoff_export_with_provenance", true).await;
}
