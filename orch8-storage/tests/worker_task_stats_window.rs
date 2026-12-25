//! `worker_task_stats(window_secs)`: terminal rows are windowed by
//! `completed_at`, live gauges are not, `None` keeps lifetime counts.
//! Runs on `SQLite` and (when `DATABASE_URL` is set) Postgres.

use chrono::{Duration, Utc};
use serde_json::json;

use orch8_storage::backend_test;
use orch8_storage::testing::fixtures::{InstanceBuilder, SequenceBuilder, WorkerTaskBuilder};
use orch8_types::filter::Pagination;
use orch8_types::ids::InstanceId;
use orch8_types::worker::{WorkerTask, WorkerTaskState};
use orch8_types::worker_filter::WorkerTaskFilter;

fn task(
    instance_id: InstanceId,
    n: usize,
    handler: &str,
    state: WorkerTaskState,
    age_secs: i64,
) -> WorkerTask {
    let terminal = matches!(state, WorkerTaskState::Completed | WorkerTaskState::Failed);
    let at = Utc::now() - Duration::seconds(age_secs);
    let mut task = WorkerTaskBuilder::new(instance_id, &format!("step_{n}"), handler)
        .created_at(at)
        .build();
    task.state = state;
    task.completed_at = terminal.then_some(at);
    task.context = json!({});
    task
}

backend_test!(
    async fn stats_window_limits_terminal_rows_only(b) {
        let seq = SequenceBuilder::new("t").step("s", "noop").build();
        b.storage.create_sequence(&seq).await.unwrap();
        let inst = InstanceBuilder::for_sequence(&seq).build();
        b.storage.create_instance(&inst).await.unwrap();

        // 10 old successes, 3 fresh failures, 1 old failure, 1 old pending.
        let mut seeded = Vec::new();
        for _ in 0..10 {
            seeded.push((WorkerTaskState::Completed, 86_400));
        }
        for _ in 0..3 {
            seeded.push((WorkerTaskState::Failed, 5));
        }
        seeded.push((WorkerTaskState::Failed, 86_400));
        seeded.push((WorkerTaskState::Pending, 86_400));
        for (n, (state, age)) in seeded.into_iter().enumerate() {
            let t = task(inst.id, n, "h", state, age);
            b.storage.create_worker_task(&t).await.unwrap();
            if let Some(at) = t.completed_at {
                // Postgres does not insert `completed_at` on create (it is stamped
                // on resolution); set it directly.
                b.raw
                    .backdate("worker_tasks", "completed_at", "id", &t.id.to_string(), at)
                    .await;
            }
        }

        let lifetime = b.storage.worker_task_stats(None, None).await.unwrap();
        assert_eq!(lifetime.by_handler["h"]["completed"], 10, "{}", b.name());
        assert_eq!(lifetime.by_handler["h"]["failed"], 4, "{}", b.name());

        let recent = b.storage.worker_task_stats(None, Some(300)).await.unwrap();
        let h = &recent.by_handler["h"];
        assert_eq!(h.get("completed").copied().unwrap_or(0), 0, "{}", b.name());
        assert_eq!(h["failed"], 3, "{}", b.name());
        assert_eq!(h["pending"], 1, "live gauge must not be windowed ({})", b.name());
        assert_eq!(recent.by_state["failed"], 3);

        let wide = b.storage.worker_task_stats(None, Some(2 * 86_400)).await.unwrap();
        assert_eq!(wide.by_handler["h"]["completed"], 10);
        assert_eq!(wide.by_handler["h"]["failed"], 4);
    }
);

backend_test!(
    async fn default_queue_task_filter_runs_before_pagination(b) {
        let seq = SequenceBuilder::new("t").step("s", "noop").build();
        b.storage.create_sequence(&seq).await.unwrap();
        let inst = InstanceBuilder::for_sequence(&seq).build();
        b.storage.create_instance(&inst).await.unwrap();

        let matching = task(inst.id, 0, "h", WorkerTaskState::Pending, 5);
        let mut named = task(inst.id, 1, "h", WorkerTaskState::Pending, 1);
        named.queue_name = Some("default".into());
        let other = task(inst.id, 2, "other", WorkerTaskState::Pending, 1);
        for task in [&matching, &named, &other] {
            b.storage.create_worker_task(task).await.unwrap();
        }

        let tasks = b.storage.list_worker_tasks(
            &WorkerTaskFilter {
                tenant_id: Some(seq.tenant_id.clone()),
                states: Some(vec![WorkerTaskState::Pending]),
                handler_name: Some("h".into()),
                default_queue: true,
                ..WorkerTaskFilter::default()
            },
            &Pagination { limit: 1, offset: 0, sort_ascending: false },
        ).await.unwrap();
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].id, matching.id);
        assert!(tasks[0].queue_name.is_none());
    }
);

backend_test!(
    async fn worker_task_max_page_keeps_lookahead_and_breaks_timestamp_ties(b) {
        let seq = SequenceBuilder::new("t").step("s", "noop").build();
        b.storage.create_sequence(&seq).await.unwrap();
        let inst = InstanceBuilder::for_sequence(&seq).build();
        b.storage.create_instance(&inst).await.unwrap();
        let now = Utc::now();
        for n in 0..1001 {
            let mut t = task(inst.id, n, "h", WorkerTaskState::Pending, 0);
            t.created_at = now;
            b.storage.create_worker_task(&t).await.unwrap();
        }
        let filter = WorkerTaskFilter { instance_id: Some(inst.id), ..Default::default() };
        let mut pagination = Pagination { limit: 1001, offset: 0, sort_ascending: false };
        let rows = b.storage.list_worker_tasks(&filter, &pagination).await.unwrap();
        assert_eq!(rows.len(), 1001);
        assert!(rows.windows(2).all(|pair| pair[0].id > pair[1].id));
        pagination.offset = 1000;
        let last = b.storage.list_worker_tasks(&filter, &pagination).await.unwrap();
        assert_eq!(last.len(), 1);
        assert_eq!(last[0].id, rows[1000].id);
    }
);
