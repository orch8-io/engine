//! Regression tests for the delta code review (D-04, D-06) through the real
//! scheduler.

use std::sync::Arc;
use std::time::Duration;

use serde_json::json;
use tokio_util::sync::CancellationToken;

use orch8_engine::handlers::HandlerRegistry;
use orch8_engine::liveness::EngineLiveness;
use orch8_engine::scheduler::run_tick_loop_with_liveness;
use orch8_engine::testing::{TestEngine, test_scheduler_config};
use orch8_storage::testing::faulty::FaultStorage;
use orch8_storage::testing::fixtures::{SequenceBuilder, step_with_params};
use orch8_types::instance::InstanceState;

/// D-06: a persisted `sleep` step over the in-process cap is parked durably
/// for its duration (like `delay`) and then completes, instead of failing
/// permanently.
#[tokio::test]
async fn over_cap_sleep_is_a_durable_reschedule_not_a_failure() {
    let engine = TestEngine::builder().build().await;
    let seq = SequenceBuilder::new("t")
        .step_def(step_with_params(
            "nap",
            "sleep",
            json!({"duration_ms": 3_600_000_u64}),
        ))
        .step("after", "noop")
        .build();
    let id = engine.start(&seq).await;
    let started = engine.now();

    engine.tick().await;

    let inst = engine.instance(id).await;
    assert_eq!(
        inst.state,
        InstanceState::Scheduled,
        "parked, not failed: {inst:?}"
    );
    let wait = inst.next_fire_at.expect("deferred") - started;
    assert!(
        (3_599..=3_601).contains(&wait.num_seconds()),
        "parked for about an hour, got {wait}"
    );

    let wall = std::time::Instant::now();
    let done = engine.drive(id).await;
    assert_eq!(done.state, InstanceState::Completed);
    assert!(
        wall.elapsed() < Duration::from_secs(30),
        "no in-process hour-long sleep"
    );
}

/// D-04: the liveness stamp is refreshed between the claim phase and the
/// later sweeps, so one slow sweep does not age the whole iteration.
#[tokio::test]
async fn liveness_is_stamped_between_phases_of_one_iteration() {
    let inner = Arc::new(
        orch8_storage::sqlite::SqliteStorage::in_memory()
            .await
            .unwrap(),
    );
    let (storage, faults) = FaultStorage::wrap(inner);
    // Rendezvous inside the first iteration: observe before claim completion
    // and again inside its later sweep, without assuming scheduler wall time.
    let claim_phase = faults.on("claim_due_instances").times(1).pause();
    let sweep_phase = faults.on("get_signalled_instance_ids").times(1).pause();

    let mut config = test_scheduler_config();
    config.tick_interval_ms = 400;
    let liveness = Arc::new(EngineLiveness::new(
        Duration::from_millis(config.tick_interval_ms),
        Duration::ZERO,
    ));
    liveness.arm();
    let cancel = CancellationToken::new();
    let handle = tokio::spawn({
        let liveness = Arc::clone(&liveness);
        let cancel = cancel.clone();
        let storage = Arc::clone(&storage);
        async move {
            run_tick_loop_with_liveness(
                storage,
                Arc::new(HandlerRegistry::new()),
                &config,
                cancel,
                Some(liveness),
            )
            .await
        }
    });

    tokio::time::timeout(Duration::from_secs(10), claim_phase.entered())
        .await
        .expect("first claim phase entered");
    let ready_before_claim = liveness.is_ready();
    claim_phase.release();
    tokio::time::timeout(Duration::from_secs(10), sweep_phase.entered())
        .await
        .expect("same iteration reached signal sweep");
    let ready_during_sweep = liveness.is_ready();
    let iteration_still_running = !handle.is_finished();
    cancel.cancel();
    sweep_phase.release();
    tokio::time::timeout(Duration::from_secs(10), handle)
        .await
        .expect("scheduler stopped")
        .expect("scheduler task did not panic")
        .expect("scheduler exited cleanly");
    assert!(
        !ready_before_claim,
        "startup grace is not scheduler progress"
    );
    assert!(
        iteration_still_running,
        "the first iteration remains in its sweep"
    );
    assert!(
        ready_during_sweep,
        "claim completion must stamp liveness before the iteration's later sweep finishes"
    );
}
