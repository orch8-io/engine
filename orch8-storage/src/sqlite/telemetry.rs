// Trait impl methods are exempt from `too_many_arguments` (clippy skips
// lints on a signature the impl doesn't control), but these free functions
// -- extracted from what used to be trait impl bodies -- are not, so the
// allow that used to be implicit must be explicit here.
#![allow(clippy::too_many_arguments)]

#[cfg(test)]
mod tests {
    use crate::TelemetryStore as _;
    use crate::sqlite::SqliteStorage;
    use chrono::Utc;

    #[tokio::test]
    async fn mobile_dashboard_aggregates_trusted_scope_and_receive_time() {
        let store = SqliteStorage::in_memory().await.unwrap();
        let start = Utc::now() - chrono::TimeDelta::seconds(1);
        let client_time = start - chrono::TimeDelta::days(30);
        store
            .ingest_telemetry_event(
                "SyncCompleted",
                r#"{"version":"1.2","tenant_id":"foreign"}"#,
                "device",
                "iOS",
                "17",
                "1",
                "1",
                "reviewed",
                client_time,
            )
            .await
            .unwrap();
        store
            .ingest_telemetry_events_batch(&[
                crate::TelemetryEvent {
                    event_type: "InstanceFailed".into(),
                    payload: r#"{"step_name":"read"}"#.into(),
                    device_id: "device".into(),
                    os_name: "Android".into(),
                    os_version: "14".into(),
                    app_version: "1".into(),
                    sdk_version: "1".into(),
                    tenant_id: "reviewed".into(),
                    created_at: client_time,
                },
                crate::TelemetryEvent {
                    event_type: "SyncCompleted".into(),
                    payload: r#"{"version":"foreign","tenant_id":"reviewed"}"#.into(),
                    device_id: "foreign".into(),
                    os_name: "foreign".into(),
                    os_version: "1".into(),
                    app_version: "1".into(),
                    sdk_version: "1".into(),
                    tenant_id: "foreign".into(),
                    created_at: client_time,
                },
            ])
            .await
            .unwrap();
        store
            .ingest_telemetry_error(
                "fault",
                "message",
                None,
                "device",
                "iOS",
                "17",
                "1",
                "1",
                "reviewed",
                None,
                Some("checkout"),
            )
            .await
            .unwrap();
        sqlx::query(
            r#"INSERT INTO telemetry_events (event_type, payload, received_at)
            VALUES ('SyncCompleted', '{"tenant_id":"reviewed","version":"legacy"}', ?1)"#,
        )
        .bind(Utc::now().to_rfc3339())
        .execute(store.pool())
        .await
        .unwrap();

        let end = Utc::now() + chrono::TimeDelta::seconds(1);
        for (query, expected) in [
            ("sync_completed_versions", vec![("1.2".into(), 1)]),
            ("error_rate_per_sequence", vec![("checkout".into(), 1)]),
            ("top_failing_steps", vec![("read".into(), 1)]),
            (
                "device_os_breakdown",
                vec![("Android".into(), 1), ("iOS".into(), 1)],
            ),
        ] {
            assert_eq!(
                store
                    .query_telemetry_dashboard(query, "reviewed", start, end)
                    .await
                    .unwrap(),
                expected
            );
        }
        assert!(
            store
                .query_telemetry_dashboard(
                    "sync_completed_versions",
                    "reviewed",
                    client_time,
                    start
                )
                .await
                .unwrap()
                .is_empty()
        );
    }
}
