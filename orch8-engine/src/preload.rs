//! Batch preload of externalized `context.data` payloads for a tick's
//! claimed instances.
//!
//! Without this hook, each step handler that touches an externalized field
//! triggers a separate `get_externalized_state` call — an N+1 per tick.
//! The preload collects every context marker across every claimed
//! instance, issues one `batch_get_externalized_state`, and hydrates the
//! markers in place so downstream resolution (`handlers::step_block::
//! resolve_markers`) observes already-inflated values and becomes a no-op.
//!
//! Contract:
//! - Instances with no markers contribute nothing to the batched fetch.
//! - Missing payloads leave markers intact so a later resolver can detect
//!   the broken reference (same semantics as the single-item
//!   `resolve_markers` path).
//! - Storage errors are non-fatal: hydration is a best-effort optimization
//!   — if the batch fetch fails, markers remain and the per-step resolver
//!   will retry (and surface the error in its own context).

use orch8_storage::StorageBackend;
use orch8_types::ids::InstanceId;
use orch8_types::instance::TaskInstance;

use orch8_storage::externalizing::{replace_context_refs, visit_context_refs};

use crate::externalized::prepare_fetched_context_payload;
use crate::metrics;

/// Hydrate every externalized marker present in the given
/// instances' `context.data`, via a single [`StorageBackend::
/// batch_get_externalized_state`] call.
///
/// Mutates each instance's `context.data` in place, replacing marker
/// objects with their resolved payloads. Markers whose `ref_key` fails
/// to resolve are left untouched.
///
/// This function is intentionally tolerant of storage errors — the
/// preload is a throughput optimization, not a correctness boundary.
/// If the batch fetch fails, the function returns without mutating
/// instances and the caller continues as if the preload never ran.
#[tracing::instrument(skip_all, fields(instance_count = instances.len(), ref_count = tracing::field::Empty))]
pub async fn preload_externalized_markers(
    storage: &dyn StorageBackend,
    instances: &mut [TaskInstance],
) {
    // Scope each batched key to the instance whose context holds it.
    let mut ref_keys: Vec<(InstanceId, String)> = Vec::with_capacity(instances.len() * 4);
    for instance in instances.iter() {
        visit_context_refs(&instance.context.data, |key, _| {
            ref_keys.push((instance.id, key.to_owned()));
        });
    }

    if ref_keys.is_empty() {
        return;
    }

    ref_keys.sort_unstable();
    ref_keys.dedup();

    tracing::Span::current().record("ref_count", ref_keys.len());
    metrics::inc_by(metrics::PRELOAD_REFS_SCANNED, ref_keys.len() as u64);

    // Phase 2: single batched fetch. Storage errors are swallowed and
    // logged; per-step resolution will see un-hydrated markers and either
    // succeed via the fallback single-fetch path or surface the error
    // contextually.
    //
    // Timer records only on the success path. On failure we `mem::forget`
    // it so error-path durations don't pollute the success histogram's
    // p50/p99 — error count lives on its own counter.
    let timer = metrics::Timer::start(metrics::PRELOAD_BATCH_DURATION);
    let resolved = match async {
        storage
            .resources()?
            .batch_get_externalized_state(&ref_keys)
            .await
    }
    .await
    {
        Ok(map) => map,
        Err(e) => {
            std::mem::forget(timer);
            tracing::warn!(error = %e, "preload batch fetch failed; markers left un-hydrated");
            metrics::inc(metrics::PRELOAD_ERRORS);
            return;
        }
    };
    drop(timer);

    if resolved.is_empty() {
        return;
    }

    let mut slots_hydrated: u64 = 0;
    for instance in instances.iter_mut() {
        let owner = instance.id;
        replace_context_refs(&mut instance.context.data, |key, versioned| {
            let value = resolved.get(&(owner, key.to_owned()))?.clone();
            slots_hydrated += 1;
            Some(prepare_fetched_context_payload(value, versioned))
        });
    }
    metrics::inc_by(metrics::PRELOAD_REFS_HYDRATED, resolved.len() as u64);
    metrics::inc_by(metrics::PRELOAD_SLOTS_HYDRATED, slots_hydrated);
}

#[cfg(test)]
mod tests {
    use chrono::Utc;
    use orch8_storage::OptionalCapabilities as _;
    use orch8_storage::StorageBackend;
    use orch8_types::context::ExecutionContext;
    use orch8_types::ids::{InstanceId, Namespace, SequenceId, TenantId};
    use orch8_types::instance::{InstanceState, Priority, TaskInstance};
    use serde_json::json;

    use super::*;

    fn mk_instance(data: serde_json::Value) -> TaskInstance {
        let now = Utc::now();
        TaskInstance {
            claimed_at: None,
            sub_tenant: None,
            id: InstanceId::new(),
            sequence_id: SequenceId::new(),
            tenant_id: TenantId::unchecked("t"),
            namespace: Namespace::new("ns"),
            state: InstanceState::Running,
            next_fire_at: None,
            priority: Priority::Normal,
            timezone: "UTC".into(),
            metadata: json!({}),
            context: ExecutionContext {
                data,
                config: json!({}),
                audit: vec![],
                runtime: orch8_types::context::RuntimeContext::default(),
            },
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

    fn marker(ref_key: &str) -> serde_json::Value {
        json!({ "_externalized": true, "_ref": ref_key })
    }

    /// Seed the parent `task_instances` row required by the FK on
    /// `externalized_state.instance_id` (enforced in `SQLite` since M4).
    async fn seed_instance<S: StorageBackend>(storage: &S, id: InstanceId) {
        let mut inst = mk_instance(json!({}));
        inst.id = id;
        storage.create_instance(&inst).await.unwrap();
    }

    #[tokio::test]
    async fn preload_hydrates_top_level_markers_in_place() {
        let storage = orch8_storage::sqlite::SqliteStorage::in_memory()
            .await
            .unwrap();
        let inst_id = InstanceId::new();
        seed_instance(&storage, inst_id).await;
        let ref_k = format!("{}:ctx:data:big", inst_id.into_uuid());
        let payload = json!({ "huge": "x".repeat(100) });
        async {
            storage
                .resources()?
                .save_externalized_state(inst_id, &ref_k, &payload)
                .await
        }
        .await
        .unwrap();

        let mut inst = mk_instance(json!({
            "small": "keep",
            "big": marker(&ref_k),
        }));
        inst.id = inst_id;

        let mut batch = vec![inst];
        preload_externalized_markers(&storage, &mut batch).await;

        assert_eq!(batch[0].context.data["small"], json!("keep"));
        assert_eq!(batch[0].context.data["big"], payload);
    }

    #[tokio::test]
    async fn preload_leaves_unresolved_markers_intact() {
        let storage = orch8_storage::sqlite::SqliteStorage::in_memory()
            .await
            .unwrap();
        let broken = marker("nonexistent:ref");
        let mut batch = vec![mk_instance(json!({ "missing": broken.clone() }))];

        preload_externalized_markers(&storage, &mut batch).await;

        // Still a marker — preload did not invent data.
        assert_eq!(batch[0].context.data["missing"], broken);
    }

    #[tokio::test]
    async fn preload_is_noop_when_no_markers() {
        let storage = orch8_storage::sqlite::SqliteStorage::in_memory()
            .await
            .unwrap();
        let mut batch = vec![mk_instance(json!({ "a": 1, "b": "two" }))];

        preload_externalized_markers(&storage, &mut batch).await;

        assert_eq!(batch[0].context.data, json!({ "a": 1, "b": "two" }));
    }

    #[tokio::test]
    async fn preload_is_noop_for_empty_batch() {
        let storage = orch8_storage::sqlite::SqliteStorage::in_memory()
            .await
            .unwrap();
        let mut batch: Vec<TaskInstance> = Vec::new();
        // Must not panic, must not make storage calls that matter.
        preload_externalized_markers(&storage, &mut batch).await;
    }

    /// STO-N1: a marker is plain JSON, so another instance (e.g. via a forged
    /// worker output merged into context) can name the owner's `ref_key`.
    /// Only the owner may hydrate it.
    #[tokio::test]
    async fn preload_does_not_hydrate_foreign_refs() {
        let storage = orch8_storage::sqlite::SqliteStorage::in_memory()
            .await
            .unwrap();
        let owner = InstanceId::new();
        seed_instance(&storage, owner).await;
        let ref_k = format!("{}:ctx:data:secret", owner.into_uuid());
        let payload = json!({ "secret": true });
        async {
            storage
                .resources()?
                .save_externalized_state(owner, &ref_k, &payload)
                .await
        }
        .await
        .unwrap();

        let mut owner_inst = mk_instance(json!({ "x": marker(&ref_k) }));
        owner_inst.id = owner;
        let forger = mk_instance(json!({ "x": marker(&ref_k) }));
        let mut batch = vec![owner_inst, forger];

        preload_externalized_markers(&storage, &mut batch).await;

        assert_eq!(batch[0].context.data["x"], payload);
        assert_eq!(batch[1].context.data["x"], marker(&ref_k));
    }

    #[tokio::test]
    async fn preload_ignores_non_object_data() {
        // If context.data happens to be a scalar (unusual but valid JSON),
        // preload must not panic.
        let storage = orch8_storage::sqlite::SqliteStorage::in_memory()
            .await
            .unwrap();
        let mut batch = vec![mk_instance(json!("scalar_data"))];

        preload_externalized_markers(&storage, &mut batch).await;

        assert_eq!(batch[0].context.data, json!("scalar_data"));
    }

    /// Top-level-only invariant: nested markers (one level inside a plain
    /// object field) MUST NOT be hydrated — the save site never produces
    /// them, and the preload scan deliberately walks only top-level keys.
    /// If this test ever hydrates the nested marker, the hydration scope
    /// has silently grown and the documented §8.5 contract is broken.
    #[tokio::test]
    async fn preload_does_not_hydrate_nested_markers() {
        let storage = orch8_storage::sqlite::SqliteStorage::in_memory()
            .await
            .unwrap();
        let inst_id = InstanceId::new();
        seed_instance(&storage, inst_id).await;
        let ref_k = format!("{}:ctx:data:nested", inst_id.into_uuid());
        let payload = json!({ "secret": "should_not_appear" });
        async {
            storage
                .resources()?
                .save_externalized_state(inst_id, &ref_k, &payload)
                .await
        }
        .await
        .unwrap();

        let nested_marker = marker(&ref_k);
        let mut inst = mk_instance(json!({
            "outer": {
                "inner": nested_marker.clone(),
            },
        }));
        inst.id = inst_id;

        let mut batch = vec![inst];
        preload_externalized_markers(&storage, &mut batch).await;

        // The nested marker must remain untouched — preload only walks
        // the top level. The payload from storage must NOT leak through.
        assert_eq!(
            batch[0].context.data["outer"]["inner"], nested_marker,
            "nested marker must not be hydrated; only top-level keys are externalizable"
        );
    }

    /// Partial-hit scenario: one marker resolves, one doesn't. Verifies the
    /// hydration loop continues past a missing key and mutates only the
    /// keys it can satisfy. This is the path the `SLOTS_HYDRATED` vs
    /// `REFS_HYDRATED` split metric distinguishes — if the loop ever
    /// short-circuited on first miss, the slot count would be wrong.
    #[tokio::test]
    async fn preload_partial_hit_hydrates_resolvable_leaves_others() {
        let storage = orch8_storage::sqlite::SqliteStorage::in_memory()
            .await
            .unwrap();
        let inst_id = InstanceId::new();
        seed_instance(&storage, inst_id).await;
        let ref_ok = format!("{}:ctx:data:ok", inst_id.into_uuid());
        let payload = json!({"data": "resolved"});
        async {
            storage
                .resources()?
                .save_externalized_state(inst_id, &ref_ok, &payload)
                .await
        }
        .await
        .unwrap();

        let missing_marker = marker("nonexistent:missing");
        let mut inst = mk_instance(json!({
            "ok": marker(&ref_ok),
            "missing": missing_marker.clone(),
            "plain": "untouched",
        }));
        inst.id = inst_id;

        let mut batch = vec![inst];
        preload_externalized_markers(&storage, &mut batch).await;

        assert_eq!(
            batch[0].context.data["ok"], payload,
            "resolvable marker should hydrate"
        );
        assert_eq!(
            batch[0].context.data["missing"], missing_marker,
            "unresolvable marker must stay intact for downstream error reporting"
        );
        assert_eq!(batch[0].context.data["plain"], json!("untouched"));
    }

    /// Multiple top-level markers in one instance: every top-level key that
    /// carries a marker must be hydrated in the same pass. Regression guard
    /// for a future refactor that accidentally breaks out of the inner loop
    /// after the first hit.
    #[tokio::test]
    async fn preload_hydrates_multiple_top_level_markers() {
        let storage = orch8_storage::sqlite::SqliteStorage::in_memory()
            .await
            .unwrap();
        let inst_id = InstanceId::new();
        seed_instance(&storage, inst_id).await;
        let ref_a = format!("{}:ctx:data:a", inst_id.into_uuid());
        let ref_b = format!("{}:ctx:data:b", inst_id.into_uuid());
        let payload_a = json!({"id": "A"});
        let payload_b = json!({"id": "B"});
        async {
            storage
                .resources()?
                .save_externalized_state(inst_id, &ref_a, &payload_a)
                .await
        }
        .await
        .unwrap();
        async {
            storage
                .resources()?
                .save_externalized_state(inst_id, &ref_b, &payload_b)
                .await
        }
        .await
        .unwrap();

        let mut inst = mk_instance(json!({
            "a": marker(&ref_a),
            "b": marker(&ref_b),
        }));
        inst.id = inst_id;

        let mut batch = vec![inst];
        preload_externalized_markers(&storage, &mut batch).await;

        assert_eq!(batch[0].context.data["a"], payload_a);
        assert_eq!(batch[0].context.data["b"], payload_b);
    }

    /// After the hydration loop's borrow-pattern fix (MEDIUM #8), the
    /// mutation path no longer depends on NLL extending the borrow of
    /// `value`. This test exercises the exact shape — a marker at the same
    /// key that is then mutated — to catch any regression that reintroduces
    /// a borrow-over-mutation compile hazard.
    #[tokio::test]
    async fn preload_hydration_mutates_in_place_without_borrow_regression() {
        let storage = orch8_storage::sqlite::SqliteStorage::in_memory()
            .await
            .unwrap();
        let inst_id = InstanceId::new();
        seed_instance(&storage, inst_id).await;
        let ref_k = format!("{}:ctx:data:field", inst_id.into_uuid());
        let payload = json!({ "huge": "x".repeat(1024) });
        async {
            storage
                .resources()?
                .save_externalized_state(inst_id, &ref_k, &payload)
                .await
        }
        .await
        .unwrap();

        let mut inst = mk_instance(json!({ "field": marker(&ref_k) }));
        inst.id = inst_id;
        let mut batch = vec![inst];
        preload_externalized_markers(&storage, &mut batch).await;

        // Value was replaced by the hydrated payload — not left as marker,
        // not corrupted, not duplicated into a new key.
        let obj = batch[0]
            .context
            .data
            .as_object()
            .expect("data must remain an object");
        assert_eq!(obj.len(), 1, "hydration must not invent keys");
        assert_eq!(obj["field"], payload);
    }
}
