use orch8_storage::OptionalCapabilities as _;
use std::sync::Arc;

use chrono::{Duration, Utc};
use orch8_api::test_harness::spawn_test_server_on;
use orch8_storage::{
    InstanceStore, SequenceStore,
    sqlite::SqliteStorage,
    testing::fixtures::{InstanceBuilder, SequenceBuilder},
};
use orch8_types::{
    continuity::{ContinuityExecution, ContinuityId, ExecutionEpoch, OwnershipState, RuntimeId},
    continuity_advanced::{
        EvidenceStatus, InvariantId, InvariantResult, InvariantResultId, InvariantRule,
        WorkflowInvariant,
    },
};
use serde_json::{Value, json};

#[tokio::test]
#[allow(clippy::too_many_lines)] // One report history verifies exact lookup and tenant scope together.
async fn exact_report_lookup_reaches_outside_the_history_window_and_respects_scope() {
    let storage = Arc::new(SqliteStorage::in_memory().await.unwrap());
    let sequence = SequenceBuilder::new("report-lookups")
        .step("step", "noop")
        .build();
    storage.create_sequence(&sequence).await.unwrap();
    let now = Utc::now();
    let mut owners = Vec::new();
    for _ in 0..2 {
        let run = InstanceBuilder::for_sequence(&sequence).build();
        storage.create_instance(&run).await.unwrap();
        let owner = ContinuityExecution {
            continuity_id: ContinuityId::new(),
            tenant_id: run.tenant_id,
            current_instance_id: run.id,
            owner_runtime_id: RuntimeId::new(),
            epoch: ExecutionEpoch::initial(),
            state: OwnershipState::Owned,
            updated_at: now,
        };
        async {
            storage
                .continuity()?
                .create_continuity_execution(&owner)
                .await
        }
        .await
        .unwrap();
        owners.push(owner);
    }
    let owner = &owners[0];
    let rule = WorkflowInvariant {
        id: InvariantId::new(),
        tenant_id: owner.tenant_id.clone(),
        sequence_id: sequence.id,
        sequence_version: None,
        name: "Stored effects".into(),
        rule: InvariantRule::NoUnknownEffects,
        commit_guard: false,
        enabled: true,
        created_at: now,
    };
    async { storage.invariants()?.create_workflow_invariant(&rule).await }
        .await
        .unwrap();
    let oldest = InvariantResult {
        id: InvariantResultId::new(),
        invariant_id: rule.id,
        continuity_id: owner.continuity_id,
        epoch: owner.epoch,
        status: EvidenceStatus::Fail,
        dedupe_key: "oldest".into(),
        evidence_sha256: vec![],
        summary: "Oldest stored failure".into(),
        evaluated_at: now,
    };
    assert!(
        async {
            storage
                .invariants()?
                .append_invariant_result(&owner.tenant_id, &oldest)
                .await
        }
        .await
        .unwrap()
    );
    for offset in 1..=10_000 {
        let result = InvariantResult {
            id: InvariantResultId::new(),
            dedupe_key: format!("other-{offset}"),
            evaluated_at: now + Duration::seconds(offset),
            ..oldest.clone()
        };
        assert!(
            async {
                storage
                    .invariants()?
                    .append_invariant_result(&owner.tenant_id, &result)
                    .await
            }
            .await
            .unwrap()
        );
    }
    let server = spawn_test_server_on(storage, None).await;
    let client = reqwest::Client::new();
    let path = |continuity_id| {
        format!(
            "{}/continuity/executions/{continuity_id}/invariants/results",
            server.v1_url()
        )
    };
    let read = |url, tenant| {
        client
            .get(url)
            .header("X-Tenant-Id", tenant)
            .query(&[("tenant_id", tenant)])
    };
    let tenant = owner.tenant_id.as_str();
    let recent: Vec<InvariantResult> = read(path(owner.continuity_id), tenant)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(recent.len(), 10_000);
    assert!(!recent.iter().any(|row| row.id == oldest.id));
    for (id, expected) in [
        (owner.continuity_id, json!(oldest)),
        (owners[1].continuity_id, Value::Null),
    ] {
        let response: Value = read(format!("{}/{}", path(id), oldest.id), tenant)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(
            response,
            json!({
                "tenant_id": tenant, "continuity_id": id, "result_id": oldest.id, "result": expected,
            })
        );
    }
    let foreign = read(
        format!("{}/{}", path(owner.continuity_id), oldest.id),
        "other",
    )
    .send()
    .await
    .unwrap();
    assert_eq!(foreign.status(), reqwest::StatusCode::NOT_FOUND);
}

#[tokio::test]
#[allow(clippy::too_many_lines)] // One rule inventory verifies exact lookup and every selector together.
async fn exact_rule_lookup_reaches_beyond_inventory_and_enforces_all_selectors() {
    let storage = Arc::new(SqliteStorage::in_memory().await.unwrap());
    let sequence = SequenceBuilder::new("rule-lookups")
        .step("step", "noop")
        .build();
    storage.create_sequence(&sequence).await.unwrap();
    let now = Utc::now();
    let newest = WorkflowInvariant {
        id: InvariantId::new(),
        tenant_id: sequence.tenant_id.clone(),
        sequence_id: sequence.id,
        sequence_version: Some(sequence.version),
        name: "Newest enabled rule".into(),
        rule: InvariantRule::NoUnknownEffects,
        commit_guard: false,
        enabled: true,
        created_at: now,
    };
    for offset in 1..=10_000 {
        async {
            storage
                .invariants()?
                .create_workflow_invariant(&WorkflowInvariant {
                    id: InvariantId::new(),
                    created_at: now - Duration::seconds(offset),
                    ..newest.clone()
                })
                .await
        }
        .await
        .unwrap();
    }
    async {
        storage
            .invariants()?
            .create_workflow_invariant(&newest)
            .await
    }
    .await
    .unwrap();
    let global = WorkflowInvariant {
        id: InvariantId::new(),
        sequence_version: None,
        ..newest.clone()
    };
    let disabled = WorkflowInvariant {
        id: InvariantId::new(),
        enabled: false,
        ..newest.clone()
    };
    async {
        storage
            .invariants()?
            .create_workflow_invariant(&global)
            .await
    }
    .await
    .unwrap();
    async {
        storage
            .invariants()?
            .create_workflow_invariant(&disabled)
            .await
    }
    .await
    .unwrap();

    let server = spawn_test_server_on(storage, None).await;
    let client = reqwest::Client::new();
    let base = format!("{}/continuity/invariants", server.v1_url());
    let read = |url, tenant: &str, sequence_id: orch8_types::ids::SequenceId, version: i32| {
        client.get(url).header("X-Tenant-Id", tenant).query(&[
            ("tenant_id", tenant.to_string()),
            ("sequence_id", sequence_id.to_string()),
            ("sequence_version", version.to_string()),
            ("limit", "10000".into()),
        ])
    };
    let tenant = sequence.tenant_id.as_str();
    let recent: Vec<WorkflowInvariant> = read(base.clone(), tenant, sequence.id, sequence.version)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(recent.len(), 10_000);
    assert!(!recent.iter().any(|row| row.id == newest.id));
    for (id, query_tenant, query_sequence, version, expected) in [
        (
            newest.id,
            tenant,
            sequence.id,
            sequence.version,
            json!(newest),
        ),
        (
            global.id,
            tenant,
            sequence.id,
            sequence.version + 1,
            json!(global),
        ),
        (
            newest.id,
            tenant,
            sequence.id,
            sequence.version + 1,
            Value::Null,
        ),
        (
            disabled.id,
            tenant,
            sequence.id,
            sequence.version,
            Value::Null,
        ),
        (
            newest.id,
            tenant,
            orch8_types::ids::SequenceId::new(),
            sequence.version,
            Value::Null,
        ),
        (
            newest.id,
            "other",
            sequence.id,
            sequence.version,
            Value::Null,
        ),
    ] {
        let observed: Value = read(
            format!("{base}/{id}"),
            query_tenant,
            query_sequence,
            version,
        )
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
        assert_eq!(
            observed,
            json!({
                "tenant_id": query_tenant, "sequence_id": query_sequence,
                "sequence_version": version, "rule_id": id, "rule": expected,
            })
        );
    }
}
