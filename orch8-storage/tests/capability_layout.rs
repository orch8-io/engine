//! Structural/API contracts for optional domain extraction.
use orch8_storage::testing::{
    faulty::FaultStorage,
    fixtures::{InstanceBuilder, SequenceBuilder},
};
use orch8_storage::{CoreStorage, OptionalCapabilities};
use orch8_types::error::StorageError;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::fmt::Write as _;

#[test]
fn moved_domain_definitions_preserve_the_original_method_contracts() {
    // Fingerprints include signatures and default bodies, excluding comment-only
    // lines/whitespace. Intentional contract changes update the fixture explicitly.
    // Resource batching rejects nonempty writes without an atomic override.
    // Continuity adds the narrow original-claim ownership-parking command.
    let contracts = [
        (
            include_str!("../src/capabilities/resource.rs"),
            "e2b3ec8ce5802a76ece5b372eb255d954e5f68c5a6400200e3d60adf75300e67",
        ),
        (
            include_str!("../src/capabilities/mobile_sync.rs"),
            "97e3f3330fbd24a9499a7cbc3ee4117a8dea8c15412041b4fdabb3fbbeda9ea1",
        ),
        (
            include_str!("../src/capabilities/continuity.rs"),
            "fc483bb44dda08953cc21a7f589466cf70075d88d59edf9f68946cf11ecfc1b2",
        ),
        (
            include_str!("../src/capabilities/invariant.rs"),
            "5573d08c50de2409e2e2477f768a69e1b1ed8b7e0d388ec26c165b686acbcafe",
        ),
        (
            include_str!("../src/capabilities/evaluation.rs"),
            "f14f9a34ec4f334095a455f6e42c467aec9cbc9801645e971e3f5a0cb4579f74",
        ),
    ];
    for (source, expected) in contracts {
        let definition = &source[source.find("#[async_trait]").unwrap()..];
        let normalized: String = definition
            .lines()
            .filter(|line| !line.trim_start().starts_with("//"))
            .flat_map(str::chars)
            .filter(|ch| !ch.is_whitespace())
            .collect();
        let mut digest = String::with_capacity(64);
        for byte in Sha256::digest(normalized.as_bytes()) {
            let _ = write!(digest, "{byte:02x}");
        }
        assert_eq!(digest, expected);
    }
    let _: fn(
        &dyn orch8_storage::capabilities::resource::ResourceStore,
    ) -> &dyn orch8_storage::ResourceStore = |value| value;
    let _: fn(
        &dyn orch8_storage::capabilities::mobile_sync::MobileSyncStore,
    ) -> &dyn orch8_storage::MobileSyncStore = |value| value;
    let _: fn(
        &dyn orch8_storage::capabilities::continuity::ContinuityStore,
    ) -> &dyn orch8_storage::ContinuityStore = |value| value;
    let _: fn(
        &dyn orch8_storage::capabilities::invariant::InvariantStore,
    ) -> &dyn orch8_storage::InvariantStore = |value| value;
    let _: fn(
        &dyn orch8_storage::capabilities::evaluation::EvaluationStore,
    ) -> &dyn orch8_storage::EvaluationStore = |value| value;
}

#[test]
fn limited_capability_provider_fails_explicitly() {
    struct Limited;
    impl OptionalCapabilities for Limited {}
    let limited: &dyn OptionalCapabilities = &Limited;
    assert!(matches!(
        limited.resources(),
        Err(StorageError::Unsupported(_))
    ));
    assert!(matches!(
        limited.mobile_sync(),
        Err(StorageError::Unsupported(_))
    ));
    assert!(matches!(
        limited.continuity(),
        Err(StorageError::Unsupported(_))
    ));
    assert!(matches!(
        limited.invariants(),
        Err(StorageError::Unsupported(_))
    ));
    assert!(matches!(
        limited.evaluation(),
        Err(StorageError::Unsupported(_))
    ));
}

orch8_storage::backend_test!(async fn core_access_preserves_optional_encryption_and_fault_decorators(b) {
    let decorated = FaultStorage::new(b.storage.clone());
    let core: &dyn CoreStorage = &decorated;
    let sequence = SequenceBuilder::new("capability-contract").step("work", "noop").build();
    let instance = InstanceBuilder::for_sequence(&sequence).build();
    core.create_sequence(&sequence).await.unwrap();
    core.create_instance(&instance).await.unwrap();
    let resources = core.resources().unwrap();
    resources.set_instance_kv(instance.id, "private", &json!({"token":"CAPABILITY_CANARY"})).await.unwrap();
    assert_eq!(resources.get_instance_kv(instance.id, "private").await.unwrap(), Some(json!({"token":"CAPABILITY_CANARY"})));
    assert!(core.mobile_sync().is_ok());
    assert!(core.continuity().is_ok());
    assert!(core.invariants().is_ok());
    assert!(core.evaluation().is_ok());
    decorated.faults().on("get_instance_kv").times(1).fail_transient();
    assert!(matches!(resources.get_instance_kv(instance.id, "private").await, Err(StorageError::Connection(_))));
    assert_eq!(decorated.faults().calls("get_instance_kv"), 2);
} );
