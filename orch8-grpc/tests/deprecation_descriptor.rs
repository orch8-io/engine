//! Contract test against protoc's descriptor, not source-text matching.
use prost::Message;
use std::collections::BTreeSet;

const RETAINED: [&str; 9] = [
    "Health",
    "IngestTelemetryBatch",
    "PollTasks",
    "CompleteTask",
    "FailTask",
    "HeartbeatTask",
    "ReleaseTask",
    "WorkerStream",
    "ArtifactTransfer",
];
const DEPRECATED: [&str; 28] = [
    "CreateSequence",
    "GetSequence",
    "GetSequenceByName",
    "CreateInstance",
    "CreateInstancesBatch",
    "GetInstance",
    "ListInstances",
    "UpdateState",
    "UpdateContext",
    "SendSignal",
    "GetOutputs",
    "GetExecutionTree",
    "RetryInstance",
    "BulkUpdateState",
    "BulkReschedule",
    "CreateCron",
    "GetCron",
    "ListCron",
    "UpdateCron",
    "DeleteCron",
    "CreatePool",
    "GetPool",
    "ListPools",
    "DeletePool",
    "AddResource",
    "ListResources",
    "UpdateResource",
    "DeleteResource",
];

#[test]
fn deprecated_rpc_descriptor_preserves_exact_service_boundary() {
    let descriptor = prost_types::FileDescriptorSet::decode(
        &include_bytes!(concat!(env!("OUT_DIR"), "/orch8_descriptor.bin"))[..],
    )
    .unwrap();
    let file = descriptor
        .file
        .iter()
        .find(|file| file.package.as_deref() == Some("orch8"))
        .unwrap();
    let service = file
        .service
        .iter()
        .find(|service| service.name.as_deref() == Some("Orch8Service"))
        .unwrap();
    let actual = |deprecated| {
        service
            .method
            .iter()
            .filter(|method| {
                method
                    .options
                    .as_ref()
                    .and_then(|options| options.deprecated)
                    .unwrap_or(false)
                    == deprecated
            })
            .map(|method| method.name.as_deref().unwrap())
            .collect::<BTreeSet<_>>()
    };
    assert_eq!(actual(false), BTreeSet::from(RETAINED));
    assert_eq!(actual(true), BTreeSet::from(DEPRECATED));
    assert_eq!(service.method.len(), 37);
    for method in &service.method {
        let streaming = matches!(
            method.name.as_deref(),
            Some("WorkerStream" | "ArtifactTransfer")
        );
        assert_eq!(method.client_streaming.unwrap_or(false), streaming);
        assert_eq!(method.server_streaming.unwrap_or(false), streaming);
        assert!(method.input_type.as_ref().unwrap().starts_with(".orch8."));
        assert!(method.output_type.as_ref().unwrap().starts_with(".orch8."));
    }
}
