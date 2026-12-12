use super::*;
use orch8_types::deadline::{DeadlineKind, DeadlineRegistration};
use orch8_types::execution::{BlockType, ExecutionNode, NodeState};
use orch8_types::ids::ExecutionNodeId;

fn registration(at: chrono::DateTime<Utc>) -> DeadlineRegistration {
    DeadlineRegistration {
        activation_id: "activation-1".into(),
        run_id: Some("run-1".into()),
        block_id: BlockId::new("gate"),
        node_id: None,
        kind: DeadlineKind::HumanInput,
        due_at: at,
    }
}

#[tokio::test]
async fn indexed_due_timer_beyond_sixty_four_pages_wakes_on_first_tick() {
    for backend in orch8_storage::testing::backends::TestBackend::all(
        &orch8_storage::testing::backends::BackendKind::ALL,
    )
    .await
    {
        let label = backend.name();
        let raw = Arc::clone(&backend.storage);
        let seq = mk_sequence(vec![BlockDefinition::Step(Box::new(
            gate_step_with_timeout("gate", Duration::from_secs(1)),
        ))]);
        raw.create_sequence(&seq).await.unwrap();
        let mut expired = mk_waiting_instance(seq.id, chrono::Duration::hours(1), Utc::now());
        expired.context.runtime.current_step = Some(BlockId::new("gate"));
        expired.context.runtime.current_step_started_at =
            Some(Utc::now() - chrono::Duration::hours(1));
        raw.create_instance(&expired).await.unwrap();
        assert!(
            raw.replace_waiting_deadlines(
                expired.id,
                &expired.tenant_id,
                expired.updated_at,
                &[registration(Utc::now() - chrono::Duration::seconds(1))]
            )
            .await
            .unwrap()
        );
        for _ in 0..70 {
            let mut fresh = mk_waiting_instance(seq.id, chrono::Duration::zero(), Utc::now());
            fresh.context.runtime.current_step = Some(BlockId::new("gate"));
            fresh.context.runtime.current_step_started_at = Some(Utc::now());
            raw.create_instance(&fresh).await.unwrap();
        }
        let (storage, calls) = orch8_storage::testing::faulty::FaultStorage::wrap(raw);
        sweep_waiting(&storage, &mut WaitingSweepCursor::default(), 1, 1).await;
        assert_eq!(
            storage
                .get_instance(expired.id)
                .await
                .unwrap()
                .unwrap()
                .state,
            InstanceState::Scheduled,
            "{label}: due index bypasses 70 newer non-due waiters"
        );
        assert_eq!(
            calls.calls("list_instances"),
            0,
            "deadline sweep must not use OFFSET"
        );
        assert_eq!(
            calls.calls("list_instances_keyset"),
            1,
            "only one bounded legacy-reconciliation page"
        );
        assert!(
            storage
                .list_due_waiting_deadlines(Utc::now(), None, 10)
                .await
                .unwrap()
                .is_empty()
        );
    }
}

#[tokio::test]
#[allow(clippy::too_many_lines)] // Exercises retained timers and every exit in one backend fixture.
async fn deadline_keysets_guard_scope_and_clear_on_any_state_exit() {
    for backend in orch8_storage::testing::backends::TestBackend::all(
        &orch8_storage::testing::backends::BackendKind::ALL,
    )
    .await
    {
        let label = backend.name();
        let storage = Arc::clone(&backend.storage);
        let seq = mk_sequence(vec![]);
        storage.create_sequence(&seq).await.unwrap();
        let now = Utc::now();
        let mut ids = Vec::new();
        for _ in 0..3 {
            let instance = mk_waiting_instance(seq.id, chrono::Duration::zero(), now);
            storage.create_instance(&instance).await.unwrap();
            assert!(
                !storage
                    .replace_waiting_deadlines(
                        instance.id,
                        &TenantId::unchecked("foreign"),
                        instance.updated_at,
                        &[registration(now)]
                    )
                    .await
                    .unwrap()
            );
            assert!(
                !storage
                    .replace_waiting_deadlines(
                        instance.id,
                        &instance.tenant_id,
                        now - chrono::Duration::seconds(1),
                        &[registration(now)]
                    )
                    .await
                    .unwrap()
            );
            assert!(
                storage
                    .replace_waiting_deadlines(
                        instance.id,
                        &instance.tenant_id,
                        instance.updated_at,
                        &[registration(now)]
                    )
                    .await
                    .unwrap()
            );
            ids.push(instance.id);
        }
        ids.sort_unstable();
        let first = storage
            .list_due_waiting_deadlines(now, None, 2)
            .await
            .unwrap();
        assert_eq!(
            first.iter().map(|d| d.instance.id).collect::<Vec<_>>(),
            ids[..2]
        );
        let last = storage
            .list_due_waiting_deadlines(now, Some(&first[1].cursor), 2)
            .await
            .unwrap();
        assert_eq!(last.len(), 1);
        assert_eq!(last[0].instance.id, ids[2]);
        assert!(
            storage
                .list_due_waiting_deadlines(now, None, 0)
                .await
                .unwrap()
                .is_empty()
        );
        for id in ids {
            assert!(
                storage
                    .conditional_update_instance_state(
                        id,
                        InstanceState::Waiting,
                        InstanceState::Paused,
                        None
                    )
                    .await
                    .unwrap()
            );
            assert!(
                storage
                    .conditional_update_instance_state(
                        id,
                        InstanceState::Paused,
                        InstanceState::Waiting,
                        None
                    )
                    .await
                    .unwrap()
            );
        }
        assert!(
            storage
                .list_due_waiting_deadlines(now, None, 10)
                .await
                .unwrap()
                .is_empty(),
            "{label}: replacement wait cannot inherit old timers"
        );
    }
}

#[test]
fn nested_projection_uses_activation_and_ignores_completed_nodes_and_steps() {
    let gate = gate_step_with_timeout("gate", Duration::from_secs(2));
    let seq = mk_sequence(vec![BlockDefinition::Step(Box::new(gate))]);
    let mut instance = mk_waiting_instance(seq.id, chrono::Duration::zero(), Utc::now());
    instance.context.runtime.run_id = Some("run-1".into());
    // Root timer has no start: only the live node should contribute.
    let started = Utc::now() - chrono::Duration::seconds(5);
    let mut node = ExecutionNode {
        id: ExecutionNodeId::new(),
        instance_id: instance.id,
        block_id: BlockId::new("gate"),
        parent_id: None,
        block_type: BlockType::Step,
        branch_index: None,
        state: NodeState::Waiting,
        started_at: Some(started),
        completed_at: None,
    };
    let project = |node: &ExecutionNode| {
        super::super::deadlines::project(
            &instance,
            &seq,
            std::slice::from_ref(node),
            &[],
            &HashMap::new(),
        )
    };
    let first = project(&node);
    assert_eq!(first.len(), 1);
    assert!(
        first[0].due_at > started + chrono::Duration::seconds(2),
        "gate timeout remains strict >"
    );
    assert_eq!(first[0].node_id, Some(node.id));
    node.started_at = Some(started + chrono::Duration::seconds(10));
    let later = project(&node);
    assert_ne!(
        first[0].activation_id, later[0].activation_id,
        "reused loop node has a distinct timer activation"
    );
    node.state = NodeState::Completed;
    assert!(project(&node).is_empty());
    instance.context.runtime.started_at = Some(started);
    assert!(
        super::super::deadlines::project(
            &instance,
            &seq,
            &[],
            &[BlockId::new("gate")],
            &HashMap::new()
        )
        .is_empty()
    );
}
