//! One scenario matrix checks the HTTP and gRPC worker command adapters.
use chrono::Utc;
use orch8_api::test_harness::{TestServerOptions, spawn_test_server_with};
use orch8_grpc::proto::orch8_service_server::Orch8Service;
use orch8_grpc::service::Orch8GrpcService;
use orch8_storage::StorageBackend;
use orch8_storage::testing::fixtures::{
    InstanceBuilder, SequenceBuilder, StepBuilder, WorkerTaskBuilder,
};
use orch8_storage::worker_admission::{
    WorkerDispatchIntent, WorkerDispatchPublication, WorkerEffectPlan, dispatch_effect,
    dispatch_scope,
};
use orch8_storage::worker_claim::{WorkerClaimPrincipal, WorkerClaimRequest};
use orch8_storage::worker_invocation::WorkerDispatchSelection;
use orch8_types::continuity::{EffectId, EffectReceipt, EffectState, ExecutionEpoch};
use orch8_types::ids::TenantId;
use orch8_types::instance::{InstanceState, TaskInstance};
use orch8_types::worker::{WorkerClaim, WorkerTask};
use serde_json::json;
use tonic::Request;
use uuid::Uuid;

async fn held(
    storage: &dyn StorageBackend,
    browser: bool,
) -> (TaskInstance, WorkerTask, WorkerClaim) {
    let step = StepBuilder::new("work", "external").build();
    let sequence = SequenceBuilder::new("transport-parity")
        .step_def(step.clone())
        .build();
    storage.create_sequence(&sequence).await.unwrap();
    let mut instance = InstanceBuilder::for_sequence(&sequence)
        .state(InstanceState::Running)
        .build();
    // Earlier scenarios can leave other runs scheduled in the shared backend.
    // Seed this run's scheduler claim and read back the persisted fence.
    instance.claimed_at = Some(Utc::now());
    instance.context.runtime.run_id = Some(Uuid::now_v7().to_string());
    instance.context.runtime.current_step = Some(step.id.clone());
    instance.context.runtime.current_step_started_at = Some(Utc::now());
    storage.create_instance(&instance).await.unwrap();
    let instance = storage.get_instance(instance.id).await.unwrap().unwrap();
    let task = WorkerTaskBuilder::for_step(&instance, &step)
        .attempt(0)
        .created_at(Utc::now())
        .build();
    let fence = storage
        .prepare_worker_dispatch(
            &instance,
            &step.id,
            &WorkerDispatchSelection::Flat {
                step_started_at: instance.context.runtime.current_step_started_at.unwrap(),
            },
        )
        .await
        .unwrap()
        .unwrap();
    let scope = dispatch_scope(&fence);
    let proof = dispatch_effect(&task, EffectId::new());
    let now = Utc::now();
    let effect = WorkerEffectPlan::new(
        EffectReceipt {
            id: proof.effect_id,
            tenant_id: fence.tenant_id.clone(),
            continuity_id: scope.continuity_id,
            epoch: ExecutionEpoch::from_u64(scope.epoch),
            instance_id: task.instance_id,
            block_id: task.block_id.clone(),
            kind: proof.kind,
            state: EffectState::Planned,
            destination_fingerprint: proof.destination_fingerprint,
            idempotency_key: None,
            request_sha256: proof.request_sha256,
            provider_receipt_id: None,
            attempt: u32::from(task.attempt),
            created_at: now,
            updated_at: now,
        },
        false,
    );
    assert!(matches!(
        storage
            .admit_worker_dispatch(
                &WorkerDispatchIntent::new(task.clone(), fence, Some(effect)).unwrap()
            )
            .await
            .unwrap(),
        WorkerDispatchPublication::Published { .. }
    ));
    assert!(
        storage
            .conditional_update_instance_state(
                instance.id,
                InstanceState::Running,
                InstanceState::Waiting,
                None
            )
            .await
            .unwrap()
    );
    let capabilities = Some(serde_json::from_value(json!({
        "runtime_id": orch8_types::continuity::RuntimeId::new(), "kind": if browser { "browser" } else { "server" }, "trust": "registered", "handlers": ["external"],
        "observed_at": Utc::now(), "expires_at": Utc::now() + chrono::Duration::hours(1),
    })).unwrap());
    let claim = WorkerClaimRequest::new(
        WorkerClaimPrincipal::Unsecured {},
        "external".into(),
        "worker".into(),
        Some(instance.tenant_id.clone()),
        None,
        capabilities,
        1,
    )
    .unwrap();
    let claimed_task = storage
        .claim_worker_tasks_with_authority(&claim)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(claimed_task.id, task.id);
    let claim = WorkerClaim::new(
        claimed_task.worker_id.clone().unwrap(),
        claimed_task.claim_epoch,
    );
    (instance, claimed_task, claim)
}

fn scoped<T>(payload: T, tenant: &TenantId) -> Request<T> {
    let mut request = Request::new(payload);
    request
        .extensions_mut()
        .insert(orch8_grpc::auth::CallerTenant(tenant.clone()));
    request
}

#[derive(Clone, Copy, Debug)]
enum Scenario {
    CompleteReplay,
    WrongLease,
    ForeignTenant,
    BrowserLimit,
    ContextLimit,
    InvalidError,
    FailReplay,
    Cancelled,
}

orch8_storage::backend_test!(async fn http_and_grpc_worker_outcomes_match(b) {
    for scenario in [Scenario::CompleteReplay, Scenario::WrongLease, Scenario::ForeignTenant, Scenario::BrowserLimit, Scenario::ContextLimit, Scenario::InvalidError, Scenario::FailReplay, Scenario::Cancelled] {
        let max_context_bytes = u32::from(matches!(scenario, Scenario::ContextLimit));
        let server = spawn_test_server_with(b.storage.clone(), TestServerOptions { max_context_bytes, ..Default::default() }).await;
        let grpc = Orch8GrpcService::with_max_context_bytes(b.storage.clone(), max_context_bytes);
        let mut durable = Vec::new();
        for grpc_transport in [false, true] {
            let (instance, task, mut claim) = held(b.storage.as_ref(), matches!(scenario, Scenario::BrowserLimit)).await;
            let tenant = if matches!(scenario, Scenario::ForeignTenant) { TenantId::unchecked("foreign") } else { instance.tenant_id.clone() };
            if matches!(scenario, Scenario::WrongLease) { claim.claim_epoch += 1; }
            if matches!(scenario, Scenario::Cancelled) {
                assert!(b.storage.conditional_update_instance_state(instance.id, InstanceState::Waiting, InstanceState::Cancelled, None).await.unwrap());
            }
            let failure = matches!(scenario, Scenario::InvalidError | Scenario::FailReplay);
            let output = if matches!(scenario, Scenario::BrowserLimit) { json!({"large": "x".repeat(1024 * 1024)}) } else { json!({"result": "accepted"}) };
            let attempts = if matches!(scenario, Scenario::CompleteReplay | Scenario::FailReplay) { 2 } else { 1 };
            for attempt in 0..attempts {
                let error_code = matches!(scenario, Scenario::InvalidError).then(|| "invalid\ncode".to_owned());
                if grpc_transport {
                    let result = if failure {
                        grpc.fail_task(scoped(orch8_grpc::proto::FailTaskRequest { task_id: task.id.to_string(), worker_id: claim.worker_id.clone(), claim_epoch: claim.claim_epoch, message: "reported failure".into(), retryable: false, error_code }, &tenant)).await.map(|_| ())
                    } else {
                        grpc.complete_task(scoped(orch8_grpc::proto::CompleteTaskRequest { task_id: task.id.to_string(), worker_id: claim.worker_id.clone(), claim_epoch: claim.claim_epoch, output_json: if attempt == 1 { "invalid resent JSON".into() } else { output.to_string() } }, &tenant)).await.map(|_| ())
                    };
                    match scenario {
                        Scenario::WrongLease => assert_eq!(result.unwrap_err().code(), tonic::Code::FailedPrecondition),
                        Scenario::ForeignTenant => assert_eq!(result.unwrap_err().code(), tonic::Code::NotFound),
                        Scenario::BrowserLimit => assert_eq!(result.unwrap_err().code(), tonic::Code::ResourceExhausted),
                        Scenario::ContextLimit | Scenario::InvalidError => assert_eq!(result.unwrap_err().code(), tonic::Code::InvalidArgument),
                        _ => result.unwrap(),
                    }
                } else {
                    let body = if failure { json!({"worker_id":claim.worker_id,"claim_epoch":claim.claim_epoch,"message":"reported failure","retryable":false,"error_code":error_code}) }
                        else { json!({"worker_id":claim.worker_id,"claim_epoch":claim.claim_epoch,"output":if attempt == 1 { json!({"changed":true}) } else { output.clone() }}) };
                    let response = reqwest::Client::new().post(format!("{}/workers/tasks/{}/{}", server.v1_url(), task.id, if failure { "fail" } else { "complete" })).header("x-tenant-id", tenant.as_str()).json(&body).send().await.unwrap();
                    let expected = match scenario { Scenario::WrongLease => 409, Scenario::ForeignTenant => 404, Scenario::BrowserLimit | Scenario::ContextLimit => 413, Scenario::InvalidError => 400, _ => 200 };
                    assert_eq!(response.status().as_u16(), expected, "{scenario:?}: {}", response.text().await.unwrap());
                }
            }
            let saved_task = b.storage.get_worker_task(task.id).await.unwrap().unwrap();
            let saved_instance = b.storage.get_instance(instance.id).await.unwrap().unwrap();
            durable.push(json!({"task_state":saved_task.state,"output":saved_task.output,"instance_state":saved_instance.state,"data":saved_instance.context.data}));
        }
        assert_eq!(durable[0], durable[1], "{scenario:?}");
    }
} );
