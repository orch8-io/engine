use std::sync::Arc;

use chrono::{Duration, Utc};
use orch8_api::test_harness::spawn_test_server_on;
use orch8_storage::{AdminStore, sqlite::SqliteStorage};
use orch8_types::api_key::{ApiCapability, mint_scoped};
use reqwest::StatusCode;
use serde_json::Value;

#[tokio::test]
#[allow(clippy::too_many_lines)] // Keep inspection, revocation, and tenant checks on the same key history.
async fn root_can_inspect_and_revoke_an_old_key_only_in_its_selected_tenant() {
    const ROOT: &str = "api-key-lookup-test-root";
    let storage = Arc::new(SqliteStorage::in_memory().await.unwrap());
    let caps = vec![ApiCapability::Operator];
    let mut old = mint_scoped("team", "archived", None, caps.clone());
    old.record.created_at = Utc::now() - Duration::days(30);
    storage.create_api_key(&old.record).await.unwrap();
    let tenant_key = mint_scoped("team", "tenant caller", None, caps.clone());
    storage.create_api_key(&tenant_key.record).await.unwrap();
    for index in 0..1000 {
        let key = mint_scoped("team", format!("recent {index}"), None, caps.clone());
        storage.create_api_key(&key.record).await.unwrap();
    }
    let server = spawn_test_server_on(storage.clone(), Some(ROOT)).await;
    let client = reqwest::Client::new();
    let base = format!("{}/api-keys", server.v1_url());
    let detail = format!("{base}/{}", old.record.id);
    let scoped = format!("{detail}/scoped");
    let newest = client
        .get(&base)
        .header("x-api-key", ROOT)
        .query(&[("tenant_id", "team")])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Vec<Value>>()
        .await
        .unwrap();
    assert_eq!(newest.len(), 1000);
    assert!(newest.iter().all(|key| key["id"] != old.record.id));

    let response = client
        .get(&detail)
        .header("x-api-key", ROOT)
        .query(&[("tenant_id", "team")])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    assert_eq!(response.headers()["cache-control"], "no-store");
    let result: Value = response.json().await.unwrap();
    assert_eq!(result["tenant_id"], "team");
    assert_eq!(result["id"], old.record.id);
    assert_eq!(result["key"]["name"], "archived");
    assert_eq!(result["key"]["revoked"], false);
    assert!(result["key"].get("key_hash").is_none());
    assert!(result["key"].get("secret").is_none());

    let foreign: Value = client
        .get(&detail)
        .header("x-api-key", ROOT)
        .query(&[("tenant_id", "other")])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(foreign["tenant_id"], "other");
    assert!(foreign["key"].is_null());
    let wrong_owner = client
        .delete(&scoped)
        .header("x-api-key", ROOT)
        .query(&[("tenant_id", "other")])
        .send()
        .await
        .unwrap();
    assert_eq!(wrong_owner.status(), StatusCode::NOT_FOUND);
    assert!(
        !storage
            .lookup_api_key_by_hash(&old.record.key_hash)
            .await
            .unwrap()
            .unwrap()
            .revoked
    );

    for method in [reqwest::Method::GET, reqwest::Method::DELETE] {
        let path = if method == reqwest::Method::GET {
            &detail
        } else {
            &scoped
        };
        let denied = client
            .request(method, path)
            .header("x-api-key", tenant_key.secret.as_str())
            .query(&[("tenant_id", "team")])
            .send()
            .await
            .unwrap();
        assert_eq!(denied.status(), StatusCode::FORBIDDEN);
    }

    let revoked = client
        .delete(&scoped)
        .header("x-api-key", ROOT)
        .query(&[("tenant_id", "team")])
        .send()
        .await
        .unwrap();
    assert_eq!(revoked.status(), StatusCode::NO_CONTENT);
    let result: Value = client
        .get(&detail)
        .header("x-api-key", ROOT)
        .query(&[("tenant_id", "team")])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(result["key"]["revoked"], true);

    let missing_tenant = client
        .delete(&scoped)
        .header("x-api-key", ROOT)
        .send()
        .await
        .unwrap();
    assert_eq!(missing_tenant.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
#[allow(clippy::too_many_lines)] // One inventory walkthrough checks pagination, redaction, and root authorization.
async fn key_inventory_reaches_older_keys_with_root_only_redacted_pages() {
    const ROOT: &str = "api-key-inventory-test-root";
    let contract = orch8_api::client_contract::validate_contract().unwrap();
    let declared_page = contract
        .pointer("/paths/~1api-keys~1inventory~1page/get/responses/200/content/application~1json/schema/$ref")
        .and_then(Value::as_str)
        .unwrap();
    let declared_key = contract
        .pointer(declared_page.strip_prefix('#').unwrap())
        .unwrap()
        .pointer("/properties/items/items/$ref")
        .and_then(Value::as_str)
        .unwrap();
    let key_schema = contract
        .pointer(declared_key.strip_prefix('#').unwrap())
        .unwrap();
    assert!(key_schema.pointer("/properties/id").is_some());
    assert!(key_schema.pointer("/properties/key_hash").is_none());
    assert!(key_schema.pointer("/properties/secret").is_none());

    let storage = Arc::new(SqliteStorage::in_memory().await.unwrap());
    let caps = vec![ApiCapability::Operator];
    let mut expected: Vec<String> = (0..1000)
        .map(|index| format!("ak-fixture-{index:04}"))
        .collect();
    expected.extend([
        "late-old-key".into(),
        "legacy-Ａ".into(),
        "legacy-😀".into(),
        "inventory".into(),
    ]);
    expected.sort();
    let mut sample_secret = None;
    for id in &expected {
        let mut key = mint_scoped("team", id, None, caps.clone());
        key.record.id = id.clone();
        if id == "late-old-key" {
            key.record.created_at = Utc::now() - Duration::days(30);
            key.record.revoked = true;
        }
        if id == "inventory" {
            sample_secret = Some(key.secret);
        }
        storage.create_api_key(&key.record).await.unwrap();
    }
    let mut foreign = mint_scoped("other", "Foreign key", None, caps);
    foreign.record.id = "foreign".into();
    storage.create_api_key(&foreign.record).await.unwrap();
    let server = spawn_test_server_on(storage, Some(ROOT)).await;
    let client = reqwest::Client::new();
    let url = format!("{}/api-keys/inventory/page", server.v1_url());
    let read = || {
        client
            .get(&url)
            .header("x-api-key", ROOT)
            .query(&[("tenant_id", "team")])
    };
    let mut after: Option<String> = None;
    let mut observed = Vec::new();
    let mut lengths = Vec::new();
    loop {
        let mut request = read();
        if let Some(cursor) = &after {
            request = request.query(&[("after", cursor)]);
        }
        let response = request.send().await.unwrap().error_for_status().unwrap();
        assert_eq!(response.headers()["cache-control"], "no-store");
        let page: Value = response.json().await.unwrap();
        assert_eq!(page["tenant_id"], "team");
        assert_eq!(page["after"], serde_json::to_value(&after).unwrap());
        let items = page["items"].as_array().unwrap();
        lengths.push(items.len());
        for item in items {
            let id = item["id"].as_str().unwrap();
            observed.push(id.to_owned());
            assert_eq!(item["tenant_id"], "team");
            assert_eq!(item["revoked"], id == "late-old-key");
            assert!(item.get("key_hash").is_none());
            assert!(item.get("secret").is_none());
        }
        let Some(cursor) = page["next_after"].as_str() else {
            assert!(page["next_after"].is_null());
            break;
        };
        assert_eq!(observed.last().unwrap(), cursor);
        assert!(after.as_deref().is_none_or(|previous| previous < cursor));
        after = Some(cursor.to_owned());
    }
    assert_eq!(observed, expected);
    assert_eq!(lengths, [250, 250, 250, 250, 4]);
    let end: Value = read()
        .query(&[("after", "legacy-😀")])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(end["items"], serde_json::json!([]));
    assert!(end["next_after"].is_null());
    for malformed in ["&after=%00", "&after=a&after=b", "&limit=50"] {
        let response = client
            .get(format!("{url}?tenant_id=team{malformed}"))
            .header("x-api-key", ROOT)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
    let denied = client
        .get(&url)
        .header("x-api-key", sample_secret.unwrap())
        .query(&[("tenant_id", "team")])
        .send()
        .await
        .unwrap();
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);
}
