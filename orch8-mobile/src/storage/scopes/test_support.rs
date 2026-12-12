//! Real no-op catalog admission for cross-module ownership regressions.
use super::runs::{
    CatalogRunLimits, CatalogRunRequest,
    materialize::{InstanceLimits, Preparation},
};
use super::*;
use orch8_storage::testing::fixtures::{SequenceBuilder, step_with_params};
use orch8_types::{ids::InstanceId, sequence::BlockDefinition};

pub(crate) async fn scoped_run(mobile: &MobileStorage, account: &str, catalog: &str) -> InstanceId {
    let account = mobile
        .open_account_scope(account, "issuer", account)
        .await
        .unwrap();
    let scope = mobile
        .open_catalog_scope(&account, catalog, "source", "authority")
        .await
        .unwrap();
    let seq = SequenceBuilder::new("publisher")
        .name("flow")
        .block(BlockDefinition::Step(Box::new(step_with_params(
            "work",
            "noop",
            serde_json::json!({}),
        ))))
        .build();
    let digest = "b".repeat(64);
    mobile
        .accept_catalog_manifest(&scope, &[], 1, &digest)
        .await
        .unwrap();
    mobile
        .install_catalog_workflow(&scope, &serde_json::to_string(&seq).unwrap(), 1, &digest)
        .await
        .unwrap();
    sqlx::query("INSERT INTO mobile_catalog_execution_policy(account_id,catalog_id,name,version,manifest_version,manifest_digest,min_sdk_version,required_handlers) VALUES (?1,?2,'flow',1,1,?3,'0.0.0','[]')")
        .bind(scope.account_id()).bind(scope.catalog_id()).bind(&digest).execute(mobile.pool()).await.unwrap();
    mobile
        .mark_catalog_reconciled(&scope, 1, &digest)
        .await
        .unwrap();
    let run = mobile
        .prepare_catalog_run(
            &scope,
            CatalogRunRequest {
                workflow: "flow",
                version: None,
                input_json: r#"{"private":"SCOPED_CANARY"}"#,
                dedup_key: None,
            },
            CatalogRunLimits {
                global_records: 64,
                account_records: 32,
                catalog_records: 16,
                global_input_bytes: 1_048_576,
                account_input_bytes: 1_048_576,
                catalog_input_bytes: 1_048_576,
            },
        )
        .await
        .unwrap();
    let Preparation::Pending(snapshot) = mobile
        .prepare_materialization(&scope, run.id)
        .await
        .unwrap()
    else {
        panic!("pending")
    };
    let checked = snapshot
        .check(
            &std::collections::HashSet::from(["noop".to_string()]),
            env!("CARGO_PKG_VERSION"),
        )
        .unwrap();
    mobile
        .commit_materialization(
            &scope,
            checked,
            InstanceLimits {
                global: 64,
                account: 32,
                catalog: 16,
            },
            &tokio_util::sync::CancellationToken::new(),
        )
        .await
        .unwrap();
    run.id
}

/// Trusted accepted definitions for tests of the public native dispatch surface.
/// Deliberately test-only: unsigned installation is not an exported SDK method.
pub(crate) async fn install_sdk_definition(
    storage: &MobileStorage,
    scope: &CatalogScope,
    definition: &str,
    required_handlers: &[&str],
) {
    let digest = "b".repeat(64);
    storage
        .accept_catalog_manifest(scope, &[], 1, &digest)
        .await
        .unwrap();
    storage
        .install_catalog_workflow(scope, definition, 1, &digest)
        .await
        .unwrap();
    sqlx::query("INSERT INTO mobile_catalog_execution_policy(account_id,catalog_id,name,version,manifest_version,manifest_digest,min_sdk_version,required_handlers) VALUES (?1,?2,'flow',1,1,?3,'0.0.0',?4)")
        .bind(scope.account_id()).bind(scope.catalog_id()).bind(&digest)
        .bind(serde_json::to_string(required_handlers).unwrap()).execute(storage.pool()).await.unwrap();
    storage
        .mark_catalog_reconciled(scope, 1, &digest)
        .await
        .unwrap();
}

/// Deliver fixture terminal policies before native GC/version-pruning checks.
/// Zero execution capacity preserves every unrelated live/queued workflow.
pub(crate) async fn drain_noop_terminal_policies(
    storage: std::sync::Arc<dyn orch8_storage::StorageBackend>,
) {
    let handlers = std::sync::Arc::new(orch8_engine::handlers::HandlerRegistry::new());
    let permits = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
    let config = orch8_types::config::SchedulerConfig::default();
    let cache = std::sync::Arc::new(orch8_engine::sequence_cache::SequenceCache::new(
        16,
        std::time::Duration::from_secs(30),
    ));
    let cancel = tokio_util::sync::CancellationToken::new();
    for _ in 0..8 {
        orch8_engine::scheduler::tick_once(&storage, &handlers, &permits, &config, &cache, &cancel)
            .await
            .unwrap();
        if storage
            .next_recoverable_work_at(chrono::Utc::now())
            .await
            .unwrap()
            .is_none()
        {
            return;
        }
    }
    panic!("fixture terminal policies did not acknowledge; do not bypass retention protection");
}
