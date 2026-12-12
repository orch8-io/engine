//! Push-mode task wake-ups.
//!
//! A queue configured for `push` has the engine POST a signed **wake-up hint**
//! to its target URL at enqueue, instead of waiting for the next poll. The
//! envelope is id-only — `{task_id, runtime_id, reason}` — and never carries
//! params or context: no payload leaves the server without a lease. The
//! receiver reacts by polling (`POST /workers/tasks/poll`), which claims the
//! task under a lease and returns its payload. The durable `worker_tasks` row
//! is the source of truth, so a failed push only means the task waits for the
//! next regular poll (an operator can flip the queue back to `poll`).

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use orch8_storage::StorageBackend;
use orch8_types::queue_dispatch::DispatchMode;
use orch8_types::worker::WorkerTask;

use crate::metrics;

/// Push targets are tenant-configured, so the client uses the `Untrusted`
/// outbound profile (SSRF resolver, checked redirects, no proxy).
fn http_client() -> &'static reqwest::Client {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    CLIENT.get_or_init(|| {
        crate::outbound::build(
            crate::outbound::builder(crate::outbound::Profile::Untrusted)
                .pool_max_idle_per_host(4)
                .connect_timeout(Duration::from_secs(5))
                .timeout(Duration::from_secs(30)),
        )
    })
}

/// If `task`'s queue is configured for push dispatch, POST a signed envelope to
/// its target URL (best-effort, spawned). Does nothing for poll queues, unnamed
/// queues, or push queues missing a URL.
pub async fn maybe_push_task(
    storage: &dyn StorageBackend,
    tenant_id: &str,
    task: &WorkerTask,
    cancel: &CancellationToken,
) {
    let Some(queue) = task.queue_name.as_deref() else {
        return;
    };
    let cfg = match storage.get_queue_dispatch(tenant_id, queue).await {
        Ok(Some(c)) => c,
        Ok(None) => return,
        Err(e) => {
            warn!(error = %e, queue, "queue dispatch lookup failed; leaving task for poll");
            return;
        }
    };
    if cfg.mode != DispatchMode::Push {
        return;
    }
    let Some(url) = cfg.push_url else {
        warn!(queue, "push queue has no push_url; leaving task for poll");
        return;
    };

    let body = match serde_json::to_vec(&wake_envelope(task)) {
        Ok(b) => b,
        Err(e) => {
            warn!(error = %e, "failed to serialize push envelope");
            return;
        }
    };
    // Bounded: a slow or black-holed push URL under a fan-out must not pile
    // up one detached task (and socket) per enqueued task. When the pool is
    // full the wake-up is skipped; the task still waits for the next poll.
    let pool = push_pool();
    // Per-tenant cap first, so one tenant's black-holed URL can only ever
    // occupy its own share of the process-wide pool.
    let Ok(tenant_permit) = pool.tenant_semaphore(tenant_id).try_acquire_owned() else {
        metrics::inc(metrics::TASKS_PUSH_SKIPPED);
        debug!(
            queue,
            tenant_id, "tenant push cap reached; leaving task for poll"
        );
        return;
    };
    let Ok(permit) = Arc::clone(&pool.permits).try_acquire_owned() else {
        metrics::inc(metrics::TASKS_PUSH_SKIPPED);
        debug!(queue, "push pool full; leaving task for poll");
        return;
    };
    let secret = cfg.secret;
    let caller = cancel.clone();
    let shared = pool
        .cancel
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    tokio::spawn(async move {
        let _permit = permit;
        let _tenant_permit = tenant_permit;
        tokio::select! {
            () = caller.cancelled() => {}
            () = shared.cancelled() => {}
            () = send_push(&url, &body, secret.as_deref(), &shared) => {}
        }
    });
}

/// Most push wake-ups in flight per process.
const MAX_IN_FLIGHT_PUSHES: usize = 64;

/// Most push wake-ups in flight per tenant, so a single tenant with a
/// black-holed `push_url` cannot occupy the whole process-wide pool.
const MAX_IN_FLIGHT_PUSHES_PER_TENANT: usize = 16;

/// Tenant-semaphore map size above which idle entries are pruned.
const TENANT_MAP_PRUNE_AT: usize = 1024;

struct PushPool {
    permits: Arc<Semaphore>,
    tenants: std::sync::Mutex<std::collections::HashMap<String, Arc<Semaphore>>>,
    /// Cancelled (and replaced) by [`shutdown`]: every in-flight push stops.
    cancel: std::sync::Mutex<CancellationToken>,
}

impl PushPool {
    fn tenant_semaphore(&self, tenant_id: &str) -> Arc<Semaphore> {
        let mut map = self
            .tenants
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if map.len() >= TENANT_MAP_PRUNE_AT && !map.contains_key(tenant_id) {
            // Drop idle entries (no outstanding permits, no other holder).
            map.retain(|_, sem| {
                Arc::strong_count(sem) > 1
                    || sem.available_permits() < MAX_IN_FLIGHT_PUSHES_PER_TENANT
            });
        }
        Arc::clone(
            map.entry(tenant_id.to_owned())
                .or_insert_with(|| Arc::new(Semaphore::new(MAX_IN_FLIGHT_PUSHES_PER_TENANT))),
        )
    }
}

fn push_pool() -> &'static PushPool {
    static POOL: OnceLock<PushPool> = OnceLock::new();
    POOL.get_or_init(|| PushPool {
        permits: Arc::new(Semaphore::new(MAX_IN_FLIGHT_PUSHES)),
        tenants: std::sync::Mutex::new(std::collections::HashMap::new()),
        cancel: std::sync::Mutex::new(CancellationToken::new()),
    })
}

/// Stop every in-flight push wake-up (engine shutdown). Pushes started
/// afterwards (another engine in the same process) are unaffected.
pub fn shutdown() {
    let mut current = push_pool()
        .cancel
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    std::mem::replace(&mut *current, CancellationToken::new()).cancel();
}

/// Reason carried by a push wake-up for a newly enqueued task.
pub const WAKE_REASON_TASK_AVAILABLE: &str = "task_available";

/// The id-only wake-up hint: which task became claimable and, for a targeted
/// (mailbox) task, which runtime should poll. Deliberately excludes params,
/// context, handler inputs, and any other payload.
#[must_use]
pub fn wake_envelope(task: &WorkerTask) -> serde_json::Value {
    serde_json::json!({
        "task_id": task.id,
        "runtime_id": task.requirements.runtime_id,
        "reason": WAKE_REASON_TASK_AVAILABLE,
    })
}

async fn send_push(url: &str, body: &[u8], secret: Option<&str>, cancel: &CancellationToken) {
    const MAX_RETRIES: u32 = 3;
    let shown = crate::outbound::redact_url(url);
    // The API validates `push_url` at configuration time without DNS; re-check
    // at send time so a hostname that resolves to an internal address never
    // receives even the id-only wake-up hint.
    if !crate::handlers::builtin::is_url_safe(url).await {
        metrics::inc(metrics::TASKS_PUSH_FAILED);
        warn!(
            url = %shown,
            "push_url targets an internal or non-public address; blocked by SSRF guard (task remains pending)"
        );
        return;
    }
    for attempt in 0..=MAX_RETRIES {
        match post_once(url, body, secret).await {
            Ok(status) if status < 400 => {
                metrics::inc(metrics::TASKS_PUSHED);
                debug!(url = %shown, "task pushed");
                return;
            }
            Ok(status) => warn!(url = %shown, status, attempt, "push returned error status"),
            Err(e) => warn!(url = %shown, error = %e, attempt, "push request failed"),
        }
        if attempt < MAX_RETRIES {
            tokio::select! {
                () = cancel.cancelled() => return,
                () = tokio::time::sleep(Duration::from_millis(500 * u64::from(attempt + 1))) => {}
            }
        }
    }
    metrics::inc(metrics::TASKS_PUSH_FAILED);
    warn!(url = %shown, "task push failed after all retries (task remains pending)");
}

async fn post_once(url: &str, body: &[u8], secret: Option<&str>) -> Result<u16, String> {
    let mut req = http_client()
        .post(url)
        .header("Content-Type", "application/json")
        .timeout(Duration::from_secs(10));
    if let Some(secret) = secret {
        let ts = chrono::Utc::now().timestamp();
        // Reuse the outbound-webhook signing scheme so workers can verify with
        // the same logic.
        let sig = crate::webhooks::sign(secret, ts, body);
        req = req
            .header("X-Orch8-Timestamp", ts.to_string())
            .header("X-Orch8-Signature", format!("sha256={sig}"));
    }
    let resp = req
        .body(body.to_vec())
        .send()
        .await
        .map_err(|e| crate::outbound::redact_error(&e))?;
    Ok(resp.status().as_u16())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fmt::Write as _;
    use std::sync::Arc;

    use hmac::{Hmac, KeyInit, Mac};
    use orch8_storage::sqlite::SqliteStorage;
    use orch8_types::queue_dispatch::QueueDispatchConfig;
    use sha2::Sha256;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn mk_task(queue: Option<&str>) -> WorkerTask {
        WorkerTask {
            id: uuid::Uuid::now_v7(),
            instance_id: orch8_types::ids::InstanceId::new(),
            block_id: orch8_types::ids::BlockId::new("s1"),
            handler_name: "h".into(),
            queue_name: queue.map(String::from),
            requirements: orch8_types::continuity::CapsuleRequirements::default(),
            params: serde_json::json!({ "x": 1 }),
            context: serde_json::json!({}),
            attempt: 0,
            timeout_ms: None,
            state: orch8_types::worker::WorkerTaskState::Pending,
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
            created_at: chrono::Utc::now(),
            effect_id: None,
            continuity_epoch: None,
            heartbeat_timeout_secs: None,
            wait_for_callback: false,
            lease_secs: None,
            carries_credentials: false,
            claimed_runtime_kind: None,
        }
    }

    fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
        haystack.windows(needle.len()).position(|w| w == needle)
    }

    #[tokio::test]
    #[serial_test::serial(push_pool)]
    async fn push_queue_posts_signed_envelope() {
        let storage: Arc<dyn StorageBackend> = Arc::new(SqliteStorage::in_memory().await.unwrap());

        // A throwaway HTTP receiver that records the first request it gets.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let url = format!("http://{addr}/push");
        let (tx, rx) = tokio::sync::oneshot::channel::<Vec<u8>>();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut acc = Vec::new();
            let mut buf = [0u8; 4096];
            // Read until we have the full headers AND the complete body (Content-Length
            // bytes) — signature verification needs the exact body, not a truncation.
            loop {
                if let Some(pos) = find_subslice(&acc, b"\r\n\r\n") {
                    let head = String::from_utf8_lossy(&acc[..pos]).to_lowercase();
                    let content_len = head
                        .lines()
                        .find_map(|l| l.strip_prefix("content-length:"))
                        .and_then(|v| v.trim().parse::<usize>().ok())
                        .unwrap_or(0);
                    if acc.len() >= pos + 4 + content_len {
                        break;
                    }
                }
                match sock.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => acc.extend_from_slice(&buf[..n]),
                }
            }
            let _ = sock
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                .await;
            let _ = tx.send(acc);
        });

        // Configure queue q1 for push to the receiver, with a signing secret.
        let now = chrono::Utc::now();
        let cfg = QueueDispatchConfig {
            tenant_id: "t1".into(),
            queue_name: "q1".into(),
            mode: DispatchMode::Push,
            push_url: Some(url.clone()),
            secret: Some("shhh".into()),
            created_at: now,
            updated_at: now,
        };
        storage.upsert_queue_dispatch(&cfg).await.unwrap();

        let task = mk_task(Some("q1"));
        let cancel = CancellationToken::new();
        // The send-time SSRF guard refuses loopback; mark this receiver safe.
        crate::handlers::builtin::mark_url_safe_for_test(&url).await;
        maybe_push_task(storage.as_ref(), "t1", &task, &cancel).await;

        let req = tokio::time::timeout(Duration::from_secs(5), rx)
            .await
            .expect("push should arrive")
            .expect("sender alive");

        let split = find_subslice(&req, b"\r\n\r\n").expect("request has a header/body boundary");
        let head = String::from_utf8_lossy(&req[..split]).to_string();
        let body = &req[split + 4..];

        // The envelope is an id-only wake-up hint: no params, no context.
        let envelope: serde_json::Value = serde_json::from_slice(body).unwrap();
        assert_eq!(envelope["task_id"], task.id.to_string());
        assert_eq!(envelope["reason"], WAKE_REASON_TASK_AVAILABLE);
        let keys: Vec<_> = envelope.as_object().unwrap().keys().cloned().collect();
        assert_eq!(keys.len(), 3, "only task_id/runtime_id/reason: {keys:?}");
        assert!(envelope.get("params").is_none() && envelope.get("context").is_none());

        // The signature is a real HMAC-SHA256 over "{timestamp}.{body}", not just a
        // header that happens to be present — recompute it with the queue secret and
        // assert it matches byte-for-byte. This catches signing the wrong bytes.
        let ts = header_value(&head, "x-orch8-timestamp").expect("timestamp header present");
        let sig = header_value(&head, "x-orch8-signature").expect("signature header present");
        let sig = sig
            .strip_prefix("sha256=")
            .expect("signature is sha256-prefixed");

        let mut mac = Hmac::<Sha256>::new_from_slice(b"shhh").unwrap();
        mac.update(ts.as_bytes());
        mac.update(b".");
        mac.update(body);
        let mut expected = String::new();
        for b in mac.finalize().into_bytes() {
            write!(expected, "{b:02x}").unwrap();
        }
        assert_eq!(
            sig, expected,
            "push signature must verify over timestamp.body"
        );
    }

    /// Extract a header value (case-insensitive name match) from a raw HTTP head.
    fn header_value(head: &str, name_lower: &str) -> Option<String> {
        head.lines().find_map(|line| {
            let (n, v) = line.split_once(':')?;
            (n.trim().eq_ignore_ascii_case(name_lower)).then(|| v.trim().to_string())
        })
    }

    #[test]
    fn wake_envelope_names_the_target_runtime_for_mailbox_tasks() {
        let mut task = mk_task(Some("q1"));
        let target = orch8_types::continuity::RuntimeId::new();
        task.requirements.runtime_id = Some(target);
        task.params = serde_json::json!({"secret": "never-leaves"});
        task.context = serde_json::json!({"data": {"pii": "x"}});
        let envelope = wake_envelope(&task);
        assert_eq!(envelope["runtime_id"], target.to_string());
        let text = envelope.to_string();
        assert!(!text.contains("never-leaves") && !text.contains("pii"));
    }

    #[tokio::test]
    async fn send_push_refuses_internal_target_at_send_time() {
        // ENG-P-N4: a push_url that (re)resolves to an internal address must
        // never receive the task envelope.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let url = format!("http://127.0.0.1:{port}/push");
        send_push(&url, b"{}", None, &CancellationToken::new()).await;
        let accepted = tokio::time::timeout(Duration::from_millis(200), listener.accept()).await;
        assert!(
            accepted.is_err(),
            "internal push target must not be contacted"
        );
    }

    /// L5-12: pushes are bounded; with the pool exhausted a wake-up is
    /// skipped (the task waits for poll) instead of spawning another task.
    #[tokio::test]
    #[serial_test::serial(push_pool)]
    async fn push_is_skipped_when_the_pool_is_full() {
        let storage: Arc<dyn StorageBackend> = Arc::new(SqliteStorage::in_memory().await.unwrap());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/push", listener.local_addr().unwrap());
        let now = chrono::Utc::now();
        storage
            .upsert_queue_dispatch(&QueueDispatchConfig {
                tenant_id: "t1".into(),
                queue_name: "q1".into(),
                mode: DispatchMode::Push,
                push_url: Some(url.clone()),
                secret: None,
                created_at: now,
                updated_at: now,
            })
            .await
            .unwrap();
        crate::handlers::builtin::mark_url_safe_for_test(&url).await;

        let held = Arc::clone(&push_pool().permits)
            .acquire_many_owned(u32::try_from(MAX_IN_FLIGHT_PUSHES).unwrap())
            .await
            .unwrap();
        maybe_push_task(
            storage.as_ref(),
            "t1",
            &mk_task(Some("q1")),
            &CancellationToken::new(),
        )
        .await;
        let accepted = tokio::time::timeout(Duration::from_millis(300), listener.accept()).await;
        assert!(
            accepted.is_err(),
            "no push may start while the pool is full"
        );
        drop(held);
    }

    /// D-07: a tenant at its cap is skipped while another tenant still
    /// pushes through the shared pool.
    #[tokio::test]
    #[serial_test::serial(push_pool)]
    async fn one_tenants_cap_does_not_starve_another_tenant() {
        let storage: Arc<dyn StorageBackend> = Arc::new(SqliteStorage::in_memory().await.unwrap());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/push", listener.local_addr().unwrap());
        let now = chrono::Utc::now();
        for tenant in ["greedy", "polite"] {
            storage
                .upsert_queue_dispatch(&QueueDispatchConfig {
                    tenant_id: tenant.into(),
                    queue_name: "q1".into(),
                    mode: DispatchMode::Push,
                    push_url: Some(url.clone()),
                    secret: None,
                    created_at: now,
                    updated_at: now,
                })
                .await
                .unwrap();
        }
        crate::handlers::builtin::mark_url_safe_for_test(&url).await;

        let held = push_pool()
            .tenant_semaphore("greedy")
            .acquire_many_owned(u32::try_from(MAX_IN_FLIGHT_PUSHES_PER_TENANT).unwrap())
            .await
            .unwrap();
        maybe_push_task(
            storage.as_ref(),
            "greedy",
            &mk_task(Some("q1")),
            &CancellationToken::new(),
        )
        .await;
        assert!(
            tokio::time::timeout(Duration::from_millis(300), listener.accept())
                .await
                .is_err(),
            "a tenant at its cap must not push"
        );
        maybe_push_task(
            storage.as_ref(),
            "polite",
            &mk_task(Some("q1")),
            &CancellationToken::new(),
        )
        .await;
        assert!(
            tokio::time::timeout(Duration::from_secs(5), listener.accept())
                .await
                .is_ok(),
            "another tenant still pushes while one is saturated"
        );
        drop(held);
    }

    #[tokio::test]
    #[serial_test::serial(push_pool)]
    async fn blackholed_tenant_is_isolated_and_cancellation_releases_both_permits() {
        let storage: Arc<dyn StorageBackend> = Arc::new(SqliteStorage::in_memory().await.unwrap());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/push", listener.local_addr().unwrap());
        crate::handlers::builtin::mark_url_safe_for_test(&url).await;
        let now = chrono::Utc::now();
        for tenant in ["blackhole", "isolated"] {
            storage
                .upsert_queue_dispatch(&QueueDispatchConfig {
                    tenant_id: tenant.into(),
                    queue_name: "q1".into(),
                    mode: DispatchMode::Push,
                    push_url: Some(url.clone()),
                    secret: None,
                    created_at: now,
                    updated_at: now,
                })
                .await
                .unwrap();
        }
        let cancel = CancellationToken::new();
        let mut sockets = Vec::new();
        for _ in 0..MAX_IN_FLIGHT_PUSHES_PER_TENANT {
            maybe_push_task(storage.as_ref(), "blackhole", &mk_task(Some("q1")), &cancel).await;
            // Keep the peer open without responding to black-hole the request.
            sockets.push(
                tokio::time::timeout(Duration::from_secs(5), listener.accept())
                    .await
                    .unwrap()
                    .unwrap(),
            );
        }
        let tenant = push_pool().tenant_semaphore("blackhole");
        assert_eq!(tenant.available_permits(), 0);
        maybe_push_task(storage.as_ref(), "isolated", &mk_task(Some("q1")), &cancel).await;
        sockets.push(
            tokio::time::timeout(Duration::from_secs(5), listener.accept())
                .await
                .unwrap()
                .unwrap(),
        );
        cancel.cancel();
        tokio::time::timeout(Duration::from_secs(2), async {
            while tenant.available_permits() != MAX_IN_FLIGHT_PUSHES_PER_TENANT
                || push_pool().permits.available_permits() != MAX_IN_FLIGHT_PUSHES
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }

    #[test]
    fn idle_tenant_entries_are_pruned_past_the_threshold() {
        let pool = PushPool {
            permits: Arc::new(Semaphore::new(1)),
            tenants: std::sync::Mutex::new(std::collections::HashMap::new()),
            cancel: std::sync::Mutex::new(CancellationToken::new()),
        };
        for i in 0..TENANT_MAP_PRUNE_AT {
            drop(pool.tenant_semaphore(&format!("t{i}")));
        }
        let busy = pool.tenant_semaphore("busy");
        let _p = Arc::clone(&busy).try_acquire_owned().unwrap();
        assert!(pool.tenants.lock().unwrap().len() <= 2);
    }
}
