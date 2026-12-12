use orch8_storage::OptionalCapabilities as _;
use std::sync::Arc;

use chrono::{Duration, Utc};
use orch8_api::test_harness::spawn_test_server_on;
use orch8_storage::{
    AttentionStore, InstanceStore, SequenceStore,
    sqlite::SqliteStorage,
    testing::fixtures::{InstanceBuilder, SequenceBuilder},
};
use orch8_types::{
    continuity::{ContinuityExecution, ContinuityId, ExecutionEpoch, OwnershipState, RuntimeId},
    continuity_advanced::{BudgetReservation, BudgetReservationId, ReservationState},
    instance::{Budget, BudgetUsage},
};

#[tokio::test]
#[allow(clippy::too_many_lines)] // Keep the inventory, exact lookup, and release lifecycle in one scenario.
async fn exact_lookup_returns_a_reservation_outside_the_recent_inventory() {
    let storage = Arc::new(SqliteStorage::in_memory().await.unwrap());
    let sequence = SequenceBuilder::new("budget-lookups")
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
    let oldest = BudgetReservation {
        id: BudgetReservationId::new(),
        continuity_id: owner.continuity_id,
        tenant_id: owner.tenant_id.clone(),
        epoch: owner.epoch,
        requested: BudgetUsage::default(),
        actual: None,
        estimation_version: "v1".into(),
        state: ReservationState::Reserved,
        created_at: now,
    };
    let budget = Budget::default();
    assert!(storage.reserve_budget(&oldest, &budget).await.unwrap());
    for seconds in 1..=1000 {
        let row = BudgetReservation {
            id: BudgetReservationId::new(),
            created_at: now + Duration::seconds(seconds),
            ..oldest.clone()
        };
        assert!(storage.reserve_budget(&row, &budget).await.unwrap());
    }

    let server = spawn_test_server_on(storage, None).await;
    let client = reqwest::Client::new();
    let url = |id| {
        format!(
            "{}/continuity/executions/{id}/budget-reservations",
            server.v1_url()
        )
    };
    let tenant = owner.tenant_id.as_str();
    let history = client
        .get(url(owner.continuity_id))
        .header("X-Tenant-Id", tenant)
        .query(&[("tenant_id", tenant)])
        .send()
        .await
        .unwrap();
    assert_eq!(history.status(), reqwest::StatusCode::OK);
    let rows: Vec<BudgetReservation> = history.json().await.unwrap();
    assert_eq!(rows.len(), 1000);
    assert!(!rows.iter().any(|row| row.id == oldest.id));

    let requested = oldest.id.to_string();
    for (continuity, count) in [(owner.continuity_id, 1), (owners[1].continuity_id, 0)] {
        let response = client
            .get(url(continuity))
            .header("X-Tenant-Id", tenant)
            .query(&[
                ("tenant_id", tenant),
                ("reservation_id", requested.as_str()),
            ])
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::OK);
        assert_eq!(
            response.headers()["x-orch8-budget-reservation-lookup"],
            requested.as_str()
        );
        let records: Vec<BudgetReservation> = response.json().await.unwrap();
        assert_eq!(records.len(), count);
        if let Some(record) = records.first() {
            assert_eq!(record, &oldest);
        }
    }
    let foreign = client
        .get(url(owner.continuity_id))
        .header("X-Tenant-Id", "other")
        .query(&[
            ("tenant_id", "other"),
            ("reservation_id", requested.as_str()),
        ])
        .send()
        .await
        .unwrap();
    assert_eq!(foreign.status(), reqwest::StatusCode::NOT_FOUND);

    let released = client
        .post(format!("{}/{requested}/release", url(owner.continuity_id)))
        .header("X-Tenant-Id", tenant)
        .json(&serde_json::json!({"tenant_id":tenant}))
        .send()
        .await
        .unwrap();
    assert_eq!(released.status(), reqwest::StatusCode::OK);
    let acknowledgement: BudgetReservation = released.json().await.unwrap();
    assert_eq!(acknowledgement.state, ReservationState::Released);
    let readback = client
        .get(url(owner.continuity_id))
        .header("X-Tenant-Id", tenant)
        .query(&[
            ("tenant_id", tenant),
            ("reservation_id", requested.as_str()),
        ])
        .send()
        .await
        .unwrap();
    assert_eq!(readback.status(), reqwest::StatusCode::OK);
    let records: Vec<BudgetReservation> = readback.json().await.unwrap();
    assert_eq!(records, [acknowledgement]);
}
