//! Regression tests for the 2026-06 deep-review fixes (`SQLite` backend).
//!
//! Each test reproduces a bug found during the review:
//!
//!   1. `recover_stale_instances` must reset `next_fire_at` (parity with
//!      Postgres) so recovered instances are immediately claimable.
//!   2. `update_node_state(Running)` must NOT overwrite an existing
//!      `started_at` on re-dispatch (COALESCE parity with Postgres). Same
//!      for the batch variants.
//!   3. `get_outputs_after_created_at` uses an inclusive bound so outputs
//!      sharing the cursor's exact timestamp are not skipped.
//!   4. `merge_context_data` serialises concurrent merges (BEGIN IMMEDIATE)
//!      so no key is lost to a read-modify-write race.
//!   5. `claim_worker_tasks_from_queue` must not double-claim under
//!      concurrent pollers (BEGIN IMMEDIATE).
//!   6. `copy_block_outputs` batch INSERT copies all rows faithfully.
//!   7. `create_instance_with_dedupe` returns `AlreadyExists` for the loser.
//!   8. `recover_stale_instances` must NOT reclaim `Waiting` instances —
//!      parked waiters never heartbeat, so the lease sweep churned every
//!      parked gate on each pass. Their liveness contract is the
//!      deadline/timeout sweep.
//!
//! Running only this file:
//!
//! ```text
//! cargo test -p orch8-storage --test review_fixes_2026_06
//! ```

use std::sync::Arc;
use std::time::Duration as StdDuration;

use chrono::{Duration, Utc};
use serde_json::json;
use uuid::Uuid;

use orch8_storage::sqlite::SqliteStorage;
use orch8_storage::{
    DedupeScope, EmitDedupeOutcome, ExecutionTreeStore, InstanceLease, InstanceStore, OutputStore,
    WorkerStore,
};
use orch8_types::context::ExecutionContext;
use orch8_types::execution::{BlockType, ExecutionNode, NodeState};
use orch8_types::ids::{BlockId, ExecutionNodeId, InstanceId, Namespace, SequenceId, TenantId};
use orch8_types::instance::{InstanceState, Priority, TaskInstance};
use orch8_types::output::BlockOutput;
use orch8_types::webhook_outbox::{WebhookOutboxEntry, WebhookOutboxStatus};
use orch8_types::worker::{WorkerTask, WorkerTaskState};

async fn store() -> SqliteStorage {
    SqliteStorage::in_memory().await.unwrap()
}

fn make_instance(state: InstanceState) -> TaskInstance {
    let now = Utc::now();
    TaskInstance {
        claimed_at: None,
        sub_tenant: None,
        id: InstanceId::new(),
        sequence_id: SequenceId::new(),
        tenant_id: TenantId::unchecked("t"),
        namespace: Namespace::new("default"),
        state,
        next_fire_at: None,
        priority: Priority::Normal,
        timezone: "UTC".into(),
        metadata: json!({}),
        context: ExecutionContext::default(),
        concurrency_key: None,
        max_concurrency: None,
        idempotency_key: None,
        session_id: None,
        parent_instance_id: None,
        budget: None,
        created_at: now,
        updated_at: now,
    }
}

fn make_node(instance_id: InstanceId, block_id: &str) -> ExecutionNode {
    ExecutionNode {
        id: ExecutionNodeId::new(),
        instance_id,
        block_id: BlockId::new(block_id),
        parent_id: None,
        block_type: BlockType::Step,
        branch_index: None,
        state: NodeState::Pending,
        started_at: None,
        completed_at: None,
    }
}

fn make_output(instance_id: InstanceId, block_id: &str) -> BlockOutput {
    BlockOutput {
        id: Uuid::now_v7(),
        instance_id,
        block_id: BlockId::new(block_id),
        output: json!({"ok": true}),
        output_ref: None,
        output_size: 10,
        attempt: 0,
        created_at: Utc::now(),
    }
}

fn pending_webhook(instance_id: InstanceId) -> WebhookOutboxEntry {
    WebhookOutboxEntry {
        id: Uuid::now_v7(),
        url: "https://hooks.example.com/terminal".into(),
        event_type: "instance.completed".into(),
        instance_id: Some(instance_id.into_uuid()),
        payload: json!({
            "event_type": "instance.completed",
            "instance_id": instance_id,
            "timestamp": Utc::now().to_rfc3339(),
            "data": {}
        }),
        attempts: 0,
        last_error: None,
        created_at: Utc::now(),
        delivery_id: Some(Uuid::now_v7()),
        status: WebhookOutboxStatus::Pending,
        next_attempt_at: None,
        claimed_at: None,
    }
}

fn make_queue_task(instance_id: InstanceId, block: &str) -> WorkerTask {
    WorkerTask {
        id: Uuid::now_v7(),
        instance_id,
        block_id: BlockId::new(block),
        handler_name: "h".into(),
        queue_name: Some("q1".into()),
        requirements: orch8_types::continuity::CapsuleRequirements::default(),
        params: json!({}),
        context: json!({}),
        attempt: 0,
        timeout_ms: None,
        state: WorkerTaskState::Pending,
        worker_id: None,
        claimed_at: None,
        heartbeat_at: None,
        claim_epoch: 0,
        resume_checkpoint: None,
        checkpoint_seq: 0,
        completed_at: None,
        output: None,
        error_message: None,
        error_retryable: None,
        created_at: Utc::now(),
        effect_id: None,
        continuity_epoch: None,
        heartbeat_timeout_secs: None,
        wait_for_callback: false,
        lease_secs: None,
        carries_credentials: false,
        claimed_runtime_kind: None,
    }
}

// ---------------------------------------------------------------------------
// 1. recover_stale_instances resets next_fire_at
// ---------------------------------------------------------------------------

#[tokio::test]
async fn recover_stale_resets_next_fire_at() {
    let s = store().await;

    // A wedged Running instance whose next_fire_at points far into the
    // future (set before it wedged) and whose updated_at is old enough to
    // cross the stale threshold.
    let mut inst = make_instance(InstanceState::Running);
    inst.next_fire_at = Some(Utc::now() + Duration::hours(6));
    inst.updated_at = Utc::now() - Duration::hours(1);
    s.create_instance(&inst).await.unwrap();

    let recovered = s
        .recover_stale_instances(StdDuration::from_secs(300))
        .await
        .unwrap();
    assert_eq!(recovered, 1, "stale instance must be recovered");

    let refreshed = s.get_instance(inst.id).await.unwrap().unwrap();
    assert_eq!(refreshed.state, InstanceState::Scheduled);
    let fire_at = refreshed
        .next_fire_at
        .expect("recovered instance keeps a concrete next_fire_at");
    assert!(
        fire_at <= Utc::now() + Duration::seconds(5),
        "next_fire_at must be reset to now so claim_due picks the instance up, got {fire_at}"
    );
}

// ---------------------------------------------------------------------------
// 8. recover_stale_instances leaves stale Waiting instances parked
// ---------------------------------------------------------------------------

#[tokio::test]
async fn recover_stale_skips_waiting_instances() {
    let s = store().await;

    // A waiting instance parked for an hour (e.g. a human-review gate with
    // no timeout) is well past the stale threshold, but nothing heartbeats
    // parked waiters — the reaper must not recycle it. A stale Running
    // instance alongside it proves the sweep still fires.
    let mut waiting = make_instance(InstanceState::Waiting);
    waiting.updated_at = Utc::now() - Duration::hours(1);
    s.create_instance(&waiting).await.unwrap();

    let mut running = make_instance(InstanceState::Running);
    running.updated_at = Utc::now() - Duration::hours(1);
    s.create_instance(&running).await.unwrap();

    let recovered = s
        .recover_stale_instances(StdDuration::from_secs(300))
        .await
        .unwrap();
    assert_eq!(recovered, 1, "only the running instance may be recovered");

    let parked = s.get_instance(waiting.id).await.unwrap().unwrap();
    assert_eq!(parked.state, InstanceState::Waiting);
    let reclaimed = s.get_instance(running.id).await.unwrap().unwrap();
    assert_eq!(reclaimed.state, InstanceState::Scheduled);
}

// ---------------------------------------------------------------------------
// H3. terminal state + durable webhook outbox are one transaction
// ---------------------------------------------------------------------------

#[tokio::test]
async fn terminal_cas_atomically_queues_and_recovers_webhook_delivery() {
    let s = store().await;
    let instance = make_instance(InstanceState::Running);
    s.create_instance(&instance).await.unwrap();
    let entry = pending_webhook(instance.id);

    let won = s
        .conditional_update_instance_state_with_outbox(
            instance.id,
            InstanceState::Running,
            InstanceState::Completed,
            None,
            std::slice::from_ref(&entry),
        )
        .await
        .unwrap();
    assert!(won);
    assert_eq!(
        s.get_instance(instance.id).await.unwrap().unwrap().state,
        InstanceState::Completed
    );
    assert_eq!(
        s.get_webhook_outbox(entry.id)
            .await
            .unwrap()
            .unwrap()
            .status,
        WebhookOutboxStatus::Pending
    );

    // A losing CAS must not leak an event for a transition that did not occur.
    let losing_entry = pending_webhook(instance.id);
    let won = s
        .conditional_update_instance_state_with_outbox(
            instance.id,
            InstanceState::Running,
            InstanceState::Failed,
            None,
            std::slice::from_ref(&losing_entry),
        )
        .await
        .unwrap();
    assert!(!won);
    assert!(
        s.get_webhook_outbox(losing_entry.id)
            .await
            .unwrap()
            .is_none()
    );

    let claimed = s.claim_due_webhook_outbox(Utc::now(), 10).await.unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].id, entry.id);
    assert_eq!(claimed[0].status, WebhookOutboxStatus::InFlight);
    assert_eq!(
        s.get_webhook_outbox(entry.id)
            .await
            .unwrap()
            .unwrap()
            .status,
        WebhookOutboxStatus::InFlight
    );

    // Simulate a dispatcher crash, recover its stale claim, then exhaust the
    // retry pass into the operator-visible parked queue.
    assert_eq!(
        s.recover_stale_webhook_claims(Utc::now() + Duration::seconds(1))
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        s.claim_due_webhook_outbox(Utc::now(), 10)
            .await
            .unwrap()
            .len(),
        1
    );
    s.fail_webhook_outbox_attempt(entry.id, "http 503", None)
        .await
        .unwrap();
    let parked = s.list_webhook_outbox(10).await.unwrap();
    assert_eq!(parked.len(), 1);
    assert_eq!(parked[0].id, entry.id);
    assert_eq!(parked[0].status, WebhookOutboxStatus::Parked);
}

#[tokio::test]
async fn webhook_row_claim_is_single_winner() {
    let s = store().await;
    let entry = pending_webhook(InstanceId::new());
    s.park_webhook(&entry).await.unwrap();

    let claimed_at = Utc::now();
    assert!(
        s.claim_webhook_outbox_row(entry.id, claimed_at)
            .await
            .unwrap()
    );
    assert!(
        !s.claim_webhook_outbox_row(entry.id, claimed_at)
            .await
            .unwrap()
    );
    let stored = s.get_webhook_outbox(entry.id).await.unwrap().unwrap();
    assert_eq!(stored.status, WebhookOutboxStatus::InFlight);
    assert_eq!(stored.claimed_at, Some(claimed_at));
}

#[tokio::test]
async fn webhook_retry_is_hidden_until_next_attempt_is_due() {
    let s = store().await;
    let entry = pending_webhook(InstanceId::new());
    s.park_webhook(&entry).await.unwrap();
    let now = Utc::now();
    assert!(s.claim_webhook_outbox_row(entry.id, now).await.unwrap());

    let retry_at = now + Duration::minutes(5);
    s.fail_webhook_outbox_attempt(entry.id, "http 503", Some(retry_at))
        .await
        .unwrap();

    assert!(
        s.claim_due_webhook_outbox(now, 10)
            .await
            .unwrap()
            .is_empty()
    );
    let due = s
        .claim_due_webhook_outbox(retry_at + Duration::milliseconds(1), 10)
        .await
        .unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].id, entry.id);
    assert_eq!(due[0].attempts, 1);
}

// ---------------------------------------------------------------------------
// H10. retry/resume starts a new run instead of inheriting old counters
// ---------------------------------------------------------------------------

#[tokio::test]
async fn run_start_is_first_writer_wins_and_reset_clears_old_budget_state() {
    let s = store().await;
    let mut instance = make_instance(InstanceState::Running);
    instance.context.runtime.current_step = Some(BlockId::new("old-step"));
    instance.context.runtime.current_step_started_at = Some(Utc::now());
    instance.context.runtime.total_steps_executed = 900;
    s.create_instance(&instance).await.unwrap();

    let first_started_at = Utc::now() - Duration::minutes(2);
    s.ensure_instance_run_started(instance.id, "run-1", first_started_at)
        .await
        .unwrap();
    // A later scheduler pass must not silently change the identity/baseline.
    s.ensure_instance_run_started(instance.id, "run-racing", Utc::now())
        .await
        .unwrap();
    let started = s.get_instance(instance.id).await.unwrap().unwrap();
    assert_eq!(started.context.runtime.run_id.as_deref(), Some("run-1"));
    assert_eq!(started.context.runtime.started_at, Some(first_started_at));

    s.reset_instance_run(instance.id, "run-2").await.unwrap();
    let reset = s.get_instance(instance.id).await.unwrap().unwrap();
    assert_eq!(reset.context.runtime.run_id.as_deref(), Some("run-2"));
    assert_eq!(reset.context.runtime.total_steps_executed, 0);
    assert!(reset.context.runtime.current_step.is_none());
    assert!(reset.context.runtime.current_step_started_at.is_none());
    assert!(reset.context.runtime.started_at.is_none());
}

// ---------------------------------------------------------------------------
// C-1. heartbeat_instance renews the lease so a still-executing step is not
// reclaimed by recover_stale_instances out from under itself.
// ---------------------------------------------------------------------------

async fn backdate_lease_heartbeat(s: &SqliteStorage, id: InstanceId) {
    sqlx::query("UPDATE task_instances SET updated_at = ? WHERE id = ?")
        .bind((Utc::now() - Duration::hours(1)).to_rfc3339())
        .bind(id.to_string())
        .execute(s.pool())
        .await
        .unwrap();
}

#[tokio::test]
async fn heartbeat_instance_prevents_stale_recovery() {
    let s = store().await;

    // A Running instance claimed long enough ago to cross the stale
    // threshold below — simulating a step that has been executing for a
    // while (not one that crashed).
    let inst = make_instance(InstanceState::Scheduled);
    s.create_instance(&inst).await.unwrap();
    let claimed = s.claim_due_instances(Utc::now(), 10, 0).await.unwrap();
    assert_eq!(claimed.len(), 1);
    let token = claimed[0].updated_at;
    backdate_lease_heartbeat(&s, inst.id).await;

    // The scheduler's heartbeat task renews the lease.
    assert_eq!(
        s.heartbeat_instance(inst.id, token).await.unwrap(),
        InstanceLease::Held
    );

    // A reaper pass with a threshold shorter than the instance's original
    // (pre-heartbeat) age must NOT reclaim it — the heartbeat's fresh
    // updated_at keeps it out of the stale window.
    let recovered = s
        .recover_stale_instances(StdDuration::from_secs(300))
        .await
        .unwrap();
    assert_eq!(
        recovered, 0,
        "a heartbeated instance must not be reclaimed as stale"
    );
    let refreshed = s.get_instance(inst.id).await.unwrap().unwrap();
    assert_eq!(refreshed.state, InstanceState::Running);
}

// L6-01: after a stall past the stale threshold the reaper resets the claim
// and another node re-claims it. The stalled node's heartbeat must report
// the lease lost (instead of silently renewing the new owner's row), and the
// new owner's heartbeat must keep working.
#[tokio::test]
async fn heartbeat_reports_lost_lease_after_reclaim() {
    let s = store().await;
    let inst = make_instance(InstanceState::Scheduled);
    s.create_instance(&inst).await.unwrap();

    // Node A claims, then stalls (no heartbeat for over an hour).
    let a = s.claim_due_instances(Utc::now(), 10, 0).await.unwrap();
    assert_eq!(a.len(), 1);
    let token_a = a[0].updated_at;
    backdate_lease_heartbeat(&s, inst.id).await;

    // The reaper resets it: A's lease is already gone before anyone re-claims.
    assert_eq!(
        s.recover_stale_instances(StdDuration::from_secs(300))
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        s.heartbeat_instance(inst.id, token_a).await.unwrap(),
        InstanceLease::Lost
    );

    // Node B claims it.
    let b = s.claim_due_instances(Utc::now(), 10, 0).await.unwrap();
    assert_eq!(b.len(), 1);
    let token_b = b[0].updated_at;
    assert_ne!(token_a, token_b);

    // A resumes: its heartbeat must not renew B's claim.
    let before = s.get_instance(inst.id).await.unwrap().unwrap().updated_at;
    assert_eq!(
        s.heartbeat_instance(inst.id, token_a).await.unwrap(),
        InstanceLease::Lost
    );
    let after = s.get_instance(inst.id).await.unwrap().unwrap().updated_at;
    assert_eq!(before, after, "a lost lease must not renew the row");
    assert_eq!(
        s.heartbeat_instance(inst.id, token_b).await.unwrap(),
        InstanceLease::Held
    );

    // The owner keeps its lease after moving the instance on itself.
    s.update_instance_state(inst.id, InstanceState::Completed, None)
        .await
        .unwrap();
    assert_eq!(
        s.heartbeat_instance(inst.id, token_b).await.unwrap(),
        InstanceLease::Held
    );
    // A deleted / unknown instance is never held.
    assert_eq!(
        s.heartbeat_instance(InstanceId::new(), token_b)
            .await
            .unwrap(),
        InstanceLease::Lost
    );
}

#[tokio::test]
async fn heartbeat_instance_is_noop_for_terminal_state() {
    let s = store().await;
    let mut inst = make_instance(InstanceState::Completed);
    inst.updated_at = Utc::now() - Duration::hours(1);
    s.create_instance(&inst).await.unwrap();

    let _ = s
        .heartbeat_instance(inst.id, inst.updated_at)
        .await
        .unwrap();

    // A completed instance's updated_at must not be disturbed by a stray
    // heartbeat racing its own completion.
    let refreshed = s.get_instance(inst.id).await.unwrap().unwrap();
    assert_eq!(refreshed.state, InstanceState::Completed);
    assert!(
        refreshed.updated_at < Utc::now() - Duration::minutes(30),
        "heartbeat must not touch a non-running/waiting instance"
    );
}

// ---------------------------------------------------------------------------
// 2. started_at survives a re-dispatch to Running
// ---------------------------------------------------------------------------

#[tokio::test]
async fn update_node_state_preserves_started_at_on_redispatch() {
    let s = store().await;
    let inst = make_instance(InstanceState::Running);
    s.create_instance(&inst).await.unwrap();
    let node = make_node(inst.id, "s1");
    s.create_execution_nodes_batch(std::slice::from_ref(&node))
        .await
        .unwrap();

    s.update_node_state(node.id, NodeState::Running)
        .await
        .unwrap();
    let first = s.get_execution_tree(inst.id).await.unwrap()[0]
        .started_at
        .expect("first Running transition sets started_at");

    // Waiting → Running again (e.g. worker retry / wake) must keep the
    // original timestamp.
    s.update_node_state(node.id, NodeState::Waiting)
        .await
        .unwrap();
    tokio::time::sleep(StdDuration::from_millis(15)).await;
    s.update_node_state(node.id, NodeState::Running)
        .await
        .unwrap();

    let second = s.get_execution_tree(inst.id).await.unwrap()[0]
        .started_at
        .unwrap();
    assert_eq!(
        first, second,
        "re-dispatch must not overwrite the original started_at"
    );
}

#[tokio::test]
async fn batch_node_updates_preserve_started_at() {
    let s = store().await;
    let inst = make_instance(InstanceState::Running);
    s.create_instance(&inst).await.unwrap();
    let node = make_node(inst.id, "s1");
    s.create_execution_nodes_batch(std::slice::from_ref(&node))
        .await
        .unwrap();

    s.update_nodes_state(&[node.id], NodeState::Running)
        .await
        .unwrap();
    let first = s.get_execution_tree(inst.id).await.unwrap()[0]
        .started_at
        .expect("batch Running transition sets started_at");

    tokio::time::sleep(StdDuration::from_millis(15)).await;
    s.update_nodes_state(&[node.id], NodeState::Running)
        .await
        .unwrap();
    let second = s.get_execution_tree(inst.id).await.unwrap()[0]
        .started_at
        .unwrap();
    assert_eq!(first, second, "batch re-transition must keep started_at");
}

// ---------------------------------------------------------------------------
// 3. get_outputs_after_created_at boundary is inclusive
// ---------------------------------------------------------------------------

#[tokio::test]
async fn outputs_after_created_at_includes_cursor_timestamp() {
    let s = store().await;
    let inst = make_instance(InstanceState::Running);
    s.create_instance(&inst).await.unwrap();

    // Two outputs sharing the exact same created_at (same-millisecond batch).
    let shared_ts = Utc::now();
    let mut a = make_output(inst.id, "a");
    a.created_at = shared_ts;
    let mut b = make_output(inst.id, "b");
    b.created_at = shared_ts;
    s.save_block_output(&a).await.unwrap();
    s.save_block_output(&b).await.unwrap();

    // Polling with the shared timestamp as the cursor must return BOTH rows
    // (inclusive bound); the old strict `>` bound returned neither, so an
    // SSE client whose first poll saw only `a` would never receive `b`.
    let outputs = s
        .get_outputs_after_created_at(inst.id, Some(shared_ts))
        .await
        .unwrap();
    assert_eq!(
        outputs.len(),
        2,
        "outputs at the cursor timestamp must not be skipped"
    );
}

// ---------------------------------------------------------------------------
// 4. merge_context_data: concurrent merges keep all keys
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_context_merges_lose_no_keys() {
    let s = Arc::new(store().await);
    let inst = make_instance(InstanceState::Running);
    s.create_instance(&inst).await.unwrap();

    let mut handles = Vec::new();
    for i in 0..16 {
        let s = Arc::clone(&s);
        let id = inst.id;
        handles.push(tokio::spawn(async move {
            s.merge_context_data(id, &format!("k{i}"), &json!(i))
                .await
                .unwrap();
        }));
    }
    for h in handles {
        h.await.unwrap();
    }

    let refreshed = s.get_instance(inst.id).await.unwrap().unwrap();
    let data = refreshed.context.data.as_object().expect("data is object");
    for i in 0..16 {
        assert!(
            data.contains_key(&format!("k{i}")),
            "key k{i} lost to a read-modify-write race"
        );
    }
}

// ---------------------------------------------------------------------------
// 5. queue claims never hand the same task to two workers
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_queue_claims_do_not_double_claim() {
    let s = Arc::new(store().await);
    let inst = make_instance(InstanceState::Running);
    s.create_instance(&inst).await.unwrap();
    for i in 0..8 {
        s.create_worker_task(&make_queue_task(inst.id, &format!("b{i}")))
            .await
            .unwrap();
    }

    let mut handles = Vec::new();
    for w in 0..4 {
        let s = Arc::clone(&s);
        handles.push(tokio::spawn(async move {
            s.claim_worker_tasks_from_queue("q1", "h", &format!("w{w}"), 8)
                .await
                .unwrap()
        }));
    }
    let mut seen = std::collections::HashSet::new();
    let mut total = 0usize;
    for h in handles {
        for task in h.await.unwrap() {
            total += 1;
            assert!(
                seen.insert(task.id),
                "task {} claimed by two workers",
                task.id
            );
        }
    }
    assert_eq!(total, 8, "every pending task claimed exactly once");
}

// ---------------------------------------------------------------------------
// 6. copy_block_outputs copies all rows faithfully (batch INSERT)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn copy_block_outputs_copies_all_rows() {
    let s = store().await;
    let src = make_instance(InstanceState::Completed);
    let dst = make_instance(InstanceState::Scheduled);
    s.create_instance(&src).await.unwrap();
    s.create_instance(&dst).await.unwrap();

    let block_ids: Vec<BlockId> = (0..20).map(|i| BlockId::new(format!("b{i}"))).collect();
    for bid in &block_ids {
        let mut out = make_output(src.id, bid.as_str());
        out.output = json!({"block": bid.as_str()});
        s.save_block_output(&out).await.unwrap();
    }

    let copied = s
        .copy_block_outputs(src.id, dst.id, &block_ids)
        .await
        .unwrap();
    assert_eq!(copied, 20);

    let dst_outputs = s.get_all_outputs(dst.id).await.unwrap();
    assert_eq!(dst_outputs.len(), 20);
    for out in &dst_outputs {
        assert_eq!(out.instance_id, dst.id);
        assert_eq!(out.output, json!({"block": out.block_id.as_str()}));
    }
}

// ---------------------------------------------------------------------------
// 7. dedupe create: loser sees AlreadyExists with the winner's id
// ---------------------------------------------------------------------------

#[tokio::test]
async fn create_instance_with_dedupe_second_call_returns_existing() {
    let s = store().await;
    let parent = make_instance(InstanceState::Running);
    s.create_instance(&parent).await.unwrap();
    let scope = DedupeScope::Parent(parent.id);

    let first_child = make_instance(InstanceState::Scheduled);
    let outcome = s
        .create_instance_with_dedupe(&scope, "once", &first_child)
        .await
        .unwrap();
    assert!(matches!(outcome, EmitDedupeOutcome::Inserted));

    let second_child = make_instance(InstanceState::Scheduled);
    let outcome = s
        .create_instance_with_dedupe(&scope, "once", &second_child)
        .await
        .unwrap();
    match outcome {
        EmitDedupeOutcome::AlreadyExists(existing) => assert_eq!(existing, first_child.id),
        EmitDedupeOutcome::Inserted => panic!("dedupe violated: second insert won"),
    }
    // The losing candidate must not have been persisted.
    assert!(s.get_instance(second_child.id).await.unwrap().is_none());
}

// I-C02: the worker-completion transitions must not undo a cancel that
// landed while the step was completing.
#[tokio::test]
async fn save_output_and_transition_does_not_resurrect_cancelled_instance() {
    let s = store().await;
    for merge in [false, true] {
        let inst = make_instance(InstanceState::Cancelled);
        s.create_instance(&inst).await.unwrap();
        let out = make_output(inst.id, "step");
        let err = if merge {
            s.save_output_merge_context_and_transition(
                &out,
                inst.id,
                &inst.context,
                InstanceState::Scheduled,
                Some(Utc::now()),
            )
            .await
            .unwrap_err()
        } else {
            s.save_output_and_transition(&out, inst.id, InstanceState::Scheduled, Some(Utc::now()))
                .await
                .unwrap_err()
        };
        assert!(
            matches!(err, orch8_types::error::StorageError::TerminalTarget { .. }),
            "got {err:?}"
        );
        let after = s.get_instance(inst.id).await.unwrap().unwrap();
        assert_eq!(after.state, InstanceState::Cancelled);
        assert!(
            s.get_all_outputs(inst.id).await.unwrap().is_empty(),
            "a rejected transition must not persist the output"
        );

        // A live instance still transitions.
        let live = make_instance(InstanceState::Waiting);
        s.create_instance(&live).await.unwrap();
        let out = make_output(live.id, "step");
        if merge {
            s.save_output_merge_context_and_transition(
                &out,
                live.id,
                &live.context,
                InstanceState::Scheduled,
                None,
            )
            .await
            .unwrap();
        } else {
            s.save_output_and_transition(&out, live.id, InstanceState::Scheduled, None)
                .await
                .unwrap();
        }
        assert_eq!(
            s.get_instance(live.id).await.unwrap().unwrap().state,
            InstanceState::Scheduled
        );
    }
}

// L3-03: storage `delete_sequence` refuses while a non-terminal instance
// runs the sequence (no caller can cascade live work away), and deletes the
// sequence plus its terminal history once nothing is live.
#[tokio::test]
async fn delete_sequence_refuses_live_instances() {
    use orch8_storage::SequenceStore;
    let s = store().await;
    let seq: orch8_types::sequence::SequenceDefinition = serde_json::from_value(json!({
        "id": Uuid::now_v7(),
        "tenant_id": "t",
        "namespace": "default",
        "name": "guarded",
        "version": 1,
        "deprecated": false,
        "blocks": [],
        "created_at": Utc::now().to_rfc3339()
    }))
    .unwrap();
    s.create_sequence(&seq).await.unwrap();
    let mut live = make_instance(InstanceState::Waiting);
    live.sequence_id = seq.id;
    s.create_instance(&live).await.unwrap();
    let mut done = make_instance(InstanceState::Completed);
    done.sequence_id = seq.id;
    s.create_instance(&done).await.unwrap();

    let err = s.delete_sequence(seq.id).await.unwrap_err();
    assert!(
        matches!(err, orch8_types::error::StorageError::Conflict(_)),
        "got {err:?}"
    );
    assert!(s.get_instance(live.id).await.unwrap().is_some());
    assert!(s.get_instance(done.id).await.unwrap().is_some());
    assert!(s.get_sequence(seq.id).await.unwrap().is_some());

    s.update_instance_state(live.id, InstanceState::Cancelled, None)
        .await
        .unwrap();
    // Isolate live-instance sequence deletion from durable terminal delivery.
    orch8_storage::testing::fixtures::acknowledge_terminal_policies(&s).await;
    s.delete_sequence(seq.id).await.unwrap();
    assert!(s.get_instance(live.id).await.unwrap().is_none());
    assert!(s.get_instance(done.id).await.unwrap().is_none());
    assert!(s.get_sequence(seq.id).await.unwrap().is_none());
}
