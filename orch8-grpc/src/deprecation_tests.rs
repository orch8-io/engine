//! Exercise the same middleware used by the listener, with an isolated recorder.
use metrics::{Counter, Gauge, Histogram, Key, KeyName, Metadata, Recorder, SharedString, Unit};
use std::collections::HashMap;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering},
};
use tonic::codegen::http;
use tower::{Layer, Service};

#[derive(Default)]
struct RequestCounts(Mutex<HashMap<Key, Arc<AtomicU64>>>);
impl Recorder for RequestCounts {
    fn describe_counter(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn describe_gauge(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn describe_histogram(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn register_counter(&self, key: &Key, _: &Metadata<'_>) -> Counter {
        Counter::from_arc(
            self.0
                .lock()
                .unwrap()
                .entry(key.clone())
                .or_default()
                .clone(),
        )
    }
    fn register_gauge(&self, _: &Key, _: &Metadata<'_>) -> Gauge {
        Gauge::noop()
    }
    fn register_histogram(&self, _: &Key, _: &Metadata<'_>) -> Histogram {
        Histogram::noop()
    }
}

#[tokio::test]
async fn deprecated_rpc_requests_count_once_at_auth_boundary() {
    let storage = Arc::new(
        orch8_storage::sqlite::SqliteStorage::in_memory()
            .await
            .unwrap(),
    );
    let layer = super::auth::GrpcAuthLayer::new(storage, None, false);
    let denied_layer = layer
        .clone()
        .with_allowed_rpc_paths(&["/orch8.Orch8Service/Health"]);
    let forwarded = Arc::new(AtomicU64::new(0));
    let inner_count = forwarded.clone();
    let mut service = layer.layer(tower::service_fn(move |_request| {
        inner_count.fetch_add(1, Ordering::Relaxed);
        std::future::ready(Ok::<_, std::convert::Infallible>(http::Response::new(
            tonic::body::Body::empty(),
        )))
    }));
    let recorder = RequestCounts::default();
    // Tonic's dispatch is inside the layer; malformed/denied attempts are also
    // usage. Exercise all declared RPCs plus attacker-controlled unknown paths.
    let names: Vec<_> = include_str!("../../proto/orch8.proto")
        .lines()
        .filter_map(|line| line.trim().strip_prefix("rpc "))
        .map(|rpc| rpc.split('(').next().unwrap())
        .collect();
    for name in &names {
        for _ in 0..2 {
            let request = http::Request::builder()
                .uri(format!("/orch8.Orch8Service/{name}"))
                .header("x-tenant-id", "tenant-sensitive")
                .body(tonic::body::Body::empty())
                .unwrap();
            let future = metrics::with_local_recorder(&recorder, || service.call(request));
            assert_eq!(future.await.unwrap().status(), http::StatusCode::OK);
        }
    }
    for path in [
        "/orch8.Orch8Service/user-controlled",
        "/other.Service/CreateSequence",
        "/orch8.Orch8Service/GetInstance/secret",
    ] {
        let request = http::Request::builder()
            .uri(path)
            .body(tonic::body::Body::empty())
            .unwrap();
        let future = metrics::with_local_recorder(&recorder, || service.call(request));
        future.await.unwrap();
    }
    assert_eq!(forwarded.load(Ordering::Relaxed), 77);
    let mut denied = denied_layer.layer(tower::service_fn(|_request| async {
        panic!("denied method must not reach the handler");
        #[allow(unreachable_code)]
        Ok::<_, std::convert::Infallible>(http::Response::new(tonic::body::Body::empty()))
    }));
    let request = http::Request::builder()
        .uri("/orch8.Orch8Service/CreateSequence")
        .body(tonic::body::Body::empty())
        .unwrap();
    let future = metrics::with_local_recorder(&recorder, || denied.call(request));
    assert_eq!(
        future.await.unwrap().headers().get("grpc-status").unwrap(),
        "7"
    );
    let counts = recorder.0.lock().unwrap();
    assert_eq!(counts.len(), 28);
    let retained = [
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
    for name in names.into_iter().filter(|name| !retained.contains(name)) {
        let key = Key::from_parts(
            "orch8_grpc_deprecated_rpc_requests_total",
            vec![metrics::Label::new("rpc", name)],
        );
        assert_eq!(key.labels().count(), 1);
        assert_eq!(
            counts
                .get(&key)
                .expect("deprecated RPC must be counted")
                .load(Ordering::Relaxed),
            if name == "CreateSequence" { 3 } else { 2 }
        );
    }
}
