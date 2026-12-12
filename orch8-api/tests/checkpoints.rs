//! End-to-end coverage for the instance checkpoint HTTP contract.

use orch8_storage::OptionalCapabilities as _;
use std::sync::Arc;

use orch8_api::test_harness::{TestServerOptions, spawn_test_server, spawn_test_server_with};
use orch8_storage::sqlite::SqliteStorage;
use orch8_types::{
    continuity::{ContinuityExecution, ContinuityId, ExecutionEpoch, OwnershipState, RuntimeId},
    ids::{InstanceId, TenantId},
};
use reqwest::header::{HeaderMap, HeaderValue};
use reqwest::{Client, StatusCode};
use serde_json::{Value, json};
use uuid::Uuid;

#[tokio::test]
#[allow(clippy::too_many_lines)] // Keep checkpoint writes and ownership epoch checks in one authenticated scenario.
async fn authenticated_checkpoint_writes_require_the_observed_ownership_epoch() {
    const ROOT: &str = "checkpoint-test-root-key";
    const TENANT: &str = "checkpoint-owner";
    const EPOCH: u64 = 9_007_199_254_740_993;

    let storage = Arc::new(SqliteStorage::in_memory().await.unwrap());
    let server = spawn_test_server_with(
        storage.clone(),
        TestServerOptions {
            root_api_key: Some(ROOT.into()),
            ..TestServerOptions::default()
        },
    )
    .await;
    let client = Client::builder()
        .default_headers(HeaderMap::from_iter([(
            reqwest::header::HeaderName::from_static("x-api-key"),
            HeaderValue::from_static(ROOT),
        )]))
        .build()
        .unwrap();
    let base = server.v1_url();
    let instance = create_instance(&client, &base, TENANT).await;
    let existing = save_checkpoint(&client, &base, TENANT, instance, json!({ "cursor": 1 })).await;
    let owner = ContinuityExecution {
        continuity_id: ContinuityId::new(),
        tenant_id: TenantId::new(TENANT).unwrap(),
        current_instance_id: InstanceId::from_uuid(instance),
        owner_runtime_id: RuntimeId::new(),
        epoch: ExecutionEpoch::from_u64(EPOCH),
        state: OwnershipState::Owned,
        updated_at: chrono::Utc::now(),
    };
    async {
        storage
            .continuity()?
            .create_continuity_execution(&owner)
            .await
    }
    .await
    .unwrap();

    let owner_url = format!("{base}/continuity/executions/{}", owner.continuity_id);
    let observed = client
        .get(&owner_url)
        .header("X-Tenant-Id", TENANT)
        .query(&[("tenant_id", TENANT)])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(observed["current_instance_id"], instance.to_string());
    assert_eq!(observed["epoch"], EPOCH);

    let checkpoints = format!("{base}/instances/{instance}/checkpoints");
    let prune = format!("{checkpoints}/prune");
    let unauthenticated = Client::new()
        .get(&checkpoints)
        .header("X-Tenant-Id", TENANT)
        .send()
        .await
        .unwrap();
    assert_eq!(unauthenticated.status(), StatusCode::UNAUTHORIZED);
    let send = |url: &str, body: Value| {
        client
            .post(url)
            .header("X-Tenant-Id", TENANT)
            .json(&body)
            .send()
    };
    let stale_save = send(
        &checkpoints,
        json!({ "checkpoint_data": { "cursor": 99 }, "expected_epoch": EPOCH - 1 }),
    )
    .await
    .unwrap();
    assert_eq!(stale_save.status(), StatusCode::CONFLICT);
    let stale_prune = send(&prune, json!({ "keep": 0, "expected_epoch": EPOCH - 1 }))
        .await
        .unwrap();
    assert_eq!(stale_prune.status(), StatusCode::CONFLICT);
    let list = || {
        client
            .get(&checkpoints)
            .header("X-Tenant-Id", TENANT)
            .send()
    };
    let before = list()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Vec<Value>>()
        .await
        .unwrap();
    assert_eq!(before.len(), 1);
    assert_eq!(before[0]["id"], existing.to_string());

    let accepted = send(
        &checkpoints,
        json!({ "checkpoint_data": { "cursor": 2 }, "expected_epoch": observed["epoch"] }),
    )
    .await
    .unwrap();
    assert_eq!(accepted.status(), StatusCode::CREATED);
    let new_id = accepted.json::<Value>().await.unwrap()["id"].clone();
    let accepted = send(
        &prune,
        json!({ "keep": 1, "expected_epoch": observed["epoch"] }),
    )
    .await
    .unwrap();
    assert_eq!(accepted.status(), StatusCode::OK);
    assert_eq!(accepted.json::<Value>().await.unwrap()["count"], 1);
    let after = list()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Vec<Value>>()
        .await
        .unwrap();
    assert_eq!(after.len(), 1);
    assert_eq!(after[0]["id"], new_id);
    assert_eq!(after[0]["checkpoint_data"], json!({ "cursor": 2 }));
}

fn sequence_body(id: Uuid, tenant: &str) -> Value {
    json!({
        "id": id,
        "tenant_id": tenant,
        "namespace": "checkpoint-tests",
        "name": "checkpoint-sequence",
        "version": 1,
        "deprecated": false,
        "blocks": [{
            "type": "step",
            "id": "step-1",
            "handler": "noop",
            "params": {},
            "cancellable": true
        }],
        "interceptors": null,
        "created_at": chrono::Utc::now().to_rfc3339()
    })
}

#[tokio::test]
async fn exact_checkpoint_lookup_reaches_beyond_history_and_is_scoped_to_the_instance() {
    let server = spawn_test_server().await;
    let client = Client::new();
    let base = server.v1_url();
    let instance = create_instance(&client, &base, "tenant-a").await;
    let other_instance = create_instance(&client, &base, "tenant-a").await;
    let old = save_checkpoint(&client, &base, "tenant-a", instance, json!({"cursor": 1})).await;
    let future = chrono::Utc::now() + chrono::Duration::seconds(10);
    for _ in 0..100 {
        async {
            server
                .storage
                .resources()?
                .save_checkpoint(&orch8_types::checkpoint::Checkpoint {
                    id: Uuid::now_v7(),
                    instance_id: InstanceId::from_uuid(instance),
                    checkpoint_data: json!({}),
                    created_at: future,
                })
                .await
        }
        .await
        .unwrap();
    }
    let read = |instance, tenant| {
        client
            .get(format!("{base}/instances/{instance}/checkpoints/{old}"))
            .header("X-Tenant-Id", tenant)
            .send()
    };
    let history = client
        .get(format!("{base}/instances/{instance}/checkpoints"))
        .header("X-Tenant-Id", "tenant-a")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Vec<Value>>()
        .await
        .unwrap();
    assert_eq!(history.len(), 100);
    assert!(history.iter().all(|row| row["id"] != old.to_string()));
    let found = read(instance, "tenant-a")
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(found["id"], old.to_string());
    assert_eq!(found["instance_id"], instance.to_string());
    assert_eq!(found["checkpoint_data"], json!({"cursor": 1}));
    assert_eq!(
        read(other_instance, "tenant-a").await.unwrap().status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        read(instance, "tenant-b").await.unwrap().status(),
        StatusCode::NOT_FOUND
    );
}

async fn create_instance(client: &Client, base: &str, tenant: &str) -> Uuid {
    let sequence_id = Uuid::now_v7();
    let response = client
        .post(format!("{base}/sequences"))
        .header("X-Tenant-Id", tenant)
        .json(&sequence_body(sequence_id, tenant))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);

    let response = client
        .post(format!("{base}/instances"))
        .header("X-Tenant-Id", tenant)
        .json(&json!({
            "sequence_id": sequence_id,
            "tenant_id": tenant,
            "namespace": "checkpoint-tests",
            "context": { "data": {}, "config": {}, "audit": [] }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    response.json::<Value>().await.unwrap()["id"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap()
}

async fn save_checkpoint(
    client: &Client,
    base: &str,
    tenant: &str,
    instance_id: Uuid,
    checkpoint_data: Value,
) -> Uuid {
    let response = client
        .post(format!("{base}/instances/{instance_id}/checkpoints"))
        .header("X-Tenant-Id", tenant)
        .json(&json!({ "checkpoint_data": checkpoint_data }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    response.json::<Value>().await.unwrap()["id"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap()
}

async fn assert_checkpoint_routes_not_found(
    client: &Client,
    base: &str,
    tenant: &str,
    instance_id: Uuid,
) {
    for (method, suffix, body) in [
        ("GET", "checkpoints", None),
        ("GET", "checkpoints/latest", None),
        (
            "POST",
            "checkpoints",
            Some(json!({ "checkpoint_data": {} })),
        ),
        ("POST", "checkpoints/prune", Some(json!({ "keep": 0 }))),
    ] {
        let mut request = match method {
            "GET" => client.get(format!("{base}/instances/{instance_id}/{suffix}")),
            "POST" => client.post(format!("{base}/instances/{instance_id}/{suffix}")),
            _ => unreachable!(),
        }
        .header("X-Tenant-Id", tenant);
        if let Some(body) = body {
            request = request.json(&body);
        }
        let response = request.send().await.unwrap();
        assert_eq!(
            response.status(),
            StatusCode::NOT_FOUND,
            "{method} {suffix}"
        );
    }
}

#[tokio::test]
async fn checkpoint_lifecycle_preserves_data_order_and_prunes_old_history() {
    let server = spawn_test_server().await;
    let client = Client::new();
    let base = server.v1_url();
    let instance_id = create_instance(&client, &base, "tenant-a").await;

    let first_id = save_checkpoint(
        &client,
        &base,
        "tenant-a",
        instance_id,
        json!({ "cursor": 1, "nested": { "ready": false } }),
    )
    .await;
    let second_id = save_checkpoint(
        &client,
        &base,
        "tenant-a",
        instance_id,
        json!({ "cursor": 2, "nested": { "ready": true } }),
    )
    .await;
    let third_id = save_checkpoint(
        &client,
        &base,
        "tenant-a",
        instance_id,
        json!({ "cursor": 3, "items": ["a", "b"] }),
    )
    .await;
    assert_ne!(first_id, second_id);
    assert_ne!(second_id, third_id);

    let response = client
        .get(format!("{base}/instances/{instance_id}/checkpoints"))
        .header("X-Tenant-Id", "tenant-a")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let checkpoints = response.json::<Vec<Value>>().await.unwrap();
    assert_eq!(checkpoints.len(), 3);
    assert_eq!(checkpoints[0]["id"], third_id.to_string());
    assert_eq!(
        checkpoints[0]["checkpoint_data"]["items"],
        json!(["a", "b"])
    );
    assert_eq!(checkpoints[2]["id"], first_id.to_string());

    let response = client
        .get(format!("{base}/instances/{instance_id}/checkpoints/latest"))
        .header("X-Tenant-Id", "tenant-a")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let latest = response.json::<Value>().await.unwrap();
    assert_eq!(latest["id"], third_id.to_string());
    assert_eq!(latest["instance_id"], instance_id.to_string());
    assert_eq!(latest["checkpoint_data"]["cursor"], 3);

    let response = client
        .post(format!("{base}/instances/{instance_id}/checkpoints/prune"))
        .header("X-Tenant-Id", "tenant-a")
        .json(&json!({ "keep": 1 }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.json::<Value>().await.unwrap()["count"], 2);

    let remaining = client
        .get(format!("{base}/instances/{instance_id}/checkpoints"))
        .header("X-Tenant-Id", "tenant-a")
        .send()
        .await
        .unwrap()
        .json::<Vec<Value>>()
        .await
        .unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0]["id"], third_id.to_string());
}

#[tokio::test]
async fn latest_checkpoint_is_not_found_until_one_is_saved() {
    let server = spawn_test_server().await;
    let client = Client::new();
    let base = server.v1_url();
    let instance_id = create_instance(&client, &base, "tenant-a").await;

    let response = client
        .get(format!("{base}/instances/{instance_id}/checkpoints/latest"))
        .header("X-Tenant-Id", "tenant-a")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn checkpoint_routes_hide_instances_from_other_tenants() {
    let server = spawn_test_server().await;
    let client = Client::new();
    let base = server.v1_url();
    let instance_id = create_instance(&client, &base, "tenant-a").await;
    let checkpoint_id = save_checkpoint(
        &client,
        &base,
        "tenant-a",
        instance_id,
        json!({ "private": true }),
    )
    .await;

    assert_checkpoint_routes_not_found(&client, &base, "tenant-b", instance_id).await;

    let checkpoints = client
        .get(format!("{base}/instances/{instance_id}/checkpoints"))
        .header("X-Tenant-Id", "tenant-a")
        .send()
        .await
        .unwrap()
        .json::<Vec<Value>>()
        .await
        .unwrap();
    assert_eq!(checkpoints.len(), 1);
    assert_eq!(checkpoints[0]["id"], checkpoint_id.to_string());
}

#[tokio::test]
async fn checkpoint_routes_return_not_found_for_unknown_instance() {
    let server = spawn_test_server().await;
    let client = Client::new();
    let base = server.v1_url();
    let instance_id = Uuid::now_v7();

    assert_checkpoint_routes_not_found(&client, &base, "tenant-a", instance_id).await;
}
