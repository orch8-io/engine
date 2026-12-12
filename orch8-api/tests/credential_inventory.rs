use std::sync::Arc;

use chrono::{Duration, Utc};
use orch8_api::test_harness::spawn_test_server_on;
use orch8_storage::{AdminStore, sqlite::SqliteStorage};
use orch8_types::{
    config::SecretString,
    credential::{CredentialDef, CredentialKind},
};
use reqwest::StatusCode;
use serde_json::Value;

#[tokio::test]
#[allow(clippy::too_many_lines)] // One inventory scenario checks pagination, metadata, and tenant scope together.
async fn credential_metadata_pages_reach_beyond_the_legacy_limit_and_preserve_scope() {
    let storage = Arc::new(SqliteStorage::in_memory().await.unwrap());
    let now = Utc::now();
    let fixture = CredentialDef {
        id: String::new(),
        tenant_id: "inventory-team".into(),
        name: "Fixture credential".into(),
        kind: CredentialKind::Oauth2,
        value: SecretString::new("fixture-value".into()),
        expires_at: Some(now - Duration::days(1)),
        refresh_url: None,
        refresh_token: Some(SecretString::new("fixture-refresh".into())),
        enabled: true,
        description: None,
        created_at: now,
        updated_at: now,
    };
    let mut expected_ids: Vec<String> = (0..1000).map(|i| format!("key-{i:04}")).collect();
    expected_ids.extend([
        "inventory".into(),
        "key-1000".into(),
        "key-Ａ".into(),
        "key-😀".into(),
    ]);
    expected_ids.sort();
    for id in &expected_ids {
        storage
            .create_credential(&CredentialDef {
                id: id.clone(),
                ..fixture.clone()
            })
            .await
            .unwrap();
    }
    storage
        .create_credential(&CredentialDef {
            id: "global".into(),
            tenant_id: String::new(),
            refresh_token: None,
            ..fixture.clone()
        })
        .await
        .unwrap();
    expected_ids.insert(0, "global".into());
    storage
        .create_credential(&CredentialDef {
            id: "foreign".into(),
            tenant_id: "other".into(),
            ..fixture
        })
        .await
        .unwrap();

    let server = spawn_test_server_on(storage, None).await;
    let client = reqwest::Client::new();
    let base = format!("{}/credentials", server.v1_url());
    let read = |url| client.get(url).header("X-Tenant-Id", "inventory-team");
    let legacy: Vec<Value> = read(base.clone())
        .query(&[("limit", "10000")])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(legacy.len(), 1000);
    assert!(legacy.iter().all(|item| item["id"] != "key-1000"));
    assert_eq!(
        read(format!("{base}/inventory"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK,
    );

    let pages = format!("{base}/inventory/page");
    let mut after: Option<String> = None;
    let mut observed = Vec::new();
    let mut page_sizes = Vec::new();
    loop {
        let mut request = read(pages.clone()).query(&[("tenant_id", "other")]);
        if let Some(cursor) = &after {
            request = request.query(&[("after", cursor)]);
        }
        let response = request.send().await.unwrap().error_for_status().unwrap();
        assert_eq!(response.headers()["cache-control"], "no-store");
        let page: Value = response.json().await.unwrap();
        assert_eq!(page["tenant_id"], "inventory-team");
        assert_eq!(page["after"], serde_json::to_value(&after).unwrap());
        let items = page["items"].as_array().unwrap();
        page_sizes.push(items.len());
        for item in items {
            let id = item["id"].as_str().unwrap();
            observed.push(id.to_owned());
            assert_eq!(
                item["tenant_id"],
                if id == "global" { "" } else { "inventory-team" }
            );
            assert!(item["expires_at"].is_string());
            assert_eq!(item["has_refresh_token"], id != "global");
            assert!(item.get("value").is_none());
            assert!(item.get("refresh_token").is_none());
        }
        let Some(cursor) = page["next_after"].as_str() else {
            assert!(page["next_after"].is_null());
            break;
        };
        assert_eq!(observed.last().unwrap(), cursor);
        assert!(after.as_deref().is_none_or(|previous| previous < cursor));
        after = Some(cursor.to_owned());
    }
    assert_eq!(page_sizes, [250, 250, 250, 250, 5]);
    assert_eq!(observed, expected_ids);

    let response = read(pages.clone())
        .query(&[("after", "key-😀")])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let end: Value = response.json().await.unwrap();
    assert_eq!(end["items"], serde_json::json!([]));
    assert!(end["next_after"].is_null());

    for query in ["?after=a&after=b", "?after=%00", "?limit=300"] {
        let response = read(format!("{pages}{query}")).send().await.unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
}
