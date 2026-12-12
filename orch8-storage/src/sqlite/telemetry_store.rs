//! Native sqlite implementation of `TelemetryStore`.

use super::SqliteStorage;

use super::async_trait;
use chrono::DateTime;
use chrono::Utc;
use orch8_types::error::StorageError;
use orch8_types::ids::InstanceId;

#[async_trait]
impl crate::TelemetryStore for SqliteStorage {
    async fn telemetry_dashboard_coverage(
        &self,
    ) -> Result<Option<crate::TelemetryDashboardCoverage>, StorageError> {
        Ok(Some(crate::TelemetryDashboardCoverage::SqliteScopedIngest))
    }

    async fn ingest_telemetry_event(
        &self,
        event_type: &str,
        payload: &str,
        device_id: &str,
        os_name: &str,
        os_version: &str,
        app_version: &str,
        sdk_version: &str,
        tenant_id: &str,
        created_at: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        let storage = self;
        let _device_id = device_id;
        let _os_version = os_version;
        let _app_version = app_version;
        let _sdk_version = sdk_version;

        let enriched = match serde_json::from_str::<serde_json::Value>(payload) {
            Ok(mut v) => {
                if let Some(obj) = v.as_object_mut() {
                    obj.entry("tenant_id")
                        .or_insert_with(|| serde_json::Value::String(tenant_id.to_string()));
                }
                v.to_string()
            }
            Err(_) => payload.to_string(),
        };
        let received_at = Utc::now();
        sqlx::query(
            "INSERT INTO telemetry_events (event_type, payload, created_at, received_at,
            dashboard_tenant_id, dashboard_received_at_us, dashboard_os_name)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        )
        .bind(event_type)
        .bind(&enriched)
        .bind(created_at.to_rfc3339())
        .bind(received_at.to_rfc3339())
        .bind(tenant_id)
        .bind(received_at.timestamp_micros())
        .bind(os_name)
        .execute(storage.pool())
        .await?;
        Ok(())
    }

    async fn record_usage_event(&self, event: &crate::UsageEvent) -> Result<(), StorageError> {
        let storage = self;

        crate::validate_usage_event(event)?;
        sqlx::query(
            "INSERT INTO usage_events \
         (tenant_id, instance_id, block_id, kind, model, input_tokens, output_tokens, created_at) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        )
        .bind(&event.tenant_id)
        .bind(event.instance_id.map(|i| i.to_string()))
        .bind(&event.block_id)
        .bind(&event.kind)
        .bind(&event.model)
        .bind(event.input_tokens)
        .bind(event.output_tokens)
        .bind(event.created_at.to_rfc3339())
        .execute(storage.pool())
        .await?;
        Ok(())
    }

    async fn query_usage(
        &self,
        tenant_id: &str,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> Result<Vec<crate::UsageAggregate>, StorageError> {
        use sqlx::Row;

        let storage = self;

        let rows = sqlx::query(
            "SELECT kind, model, COUNT(*) AS events, \
                COALESCE(SUM(input_tokens), 0) AS input_tokens, \
                COALESCE(SUM(output_tokens), 0) AS output_tokens \
         FROM usage_events \
         WHERE tenant_id = ?1 AND created_at >= ?2 AND created_at < ?3 \
         GROUP BY kind, model ORDER BY kind, model",
        )
        .bind(tenant_id)
        .bind(start.to_rfc3339())
        .bind(end.to_rfc3339())
        .fetch_all(storage.pool())
        .await?;
        Ok(rows
            .iter()
            .map(|r| crate::UsageAggregate {
                kind: r.get("kind"),
                model: r.get("model"),
                events: r.get("events"),
                input_tokens: r.get("input_tokens"),
                output_tokens: r.get("output_tokens"),
            })
            .collect())
    }

    async fn query_instance_usage_totals(
        &self,
        instance_id: InstanceId,
    ) -> Result<(i64, i64), StorageError> {
        use sqlx::Row;

        let storage = self;

        let row = sqlx::query(
            "SELECT COALESCE(SUM(input_tokens), 0) AS input_tokens, \
                COALESCE(SUM(output_tokens), 0) AS output_tokens \
         FROM usage_events WHERE instance_id = ?1 AND kind = 'llm_tokens'",
        )
        .bind(instance_id.to_string())
        .fetch_one(storage.pool())
        .await?;
        Ok((row.get("input_tokens"), row.get("output_tokens")))
    }

    async fn ingest_telemetry_events_batch(
        &self,
        events: &[crate::TelemetryEvent],
    ) -> Result<u64, StorageError> {
        let storage = self;

        if events.is_empty() {
            return Ok(0);
        }
        let mut total = 0u64;
        // Keep each 7-parameter row within SQLite's legacy 999-parameter limit.
        for chunk in events.chunks(142) {
            let mut qb: sqlx::QueryBuilder<sqlx::Sqlite> = sqlx::QueryBuilder::new(
                "INSERT INTO telemetry_events (event_type, payload, created_at, received_at,
                dashboard_tenant_id, dashboard_received_at_us, dashboard_os_name) ",
            );
            let received_at = Utc::now();
            let received_at_text = received_at.to_rfc3339();
            qb.push_values(chunk, |mut b, event| {
                let enriched = match serde_json::from_str::<serde_json::Value>(&event.payload) {
                    Ok(mut v) => {
                        if let Some(obj) = v.as_object_mut() {
                            obj.entry("tenant_id").or_insert_with(|| {
                                serde_json::Value::String(event.tenant_id.clone())
                            });
                        }
                        v.to_string()
                    }
                    Err(_) => event.payload.clone(),
                };
                b.push_bind(&event.event_type);
                b.push_bind(enriched);
                b.push_bind(event.created_at.to_rfc3339());
                b.push_bind(received_at_text.clone());
                b.push_bind(&event.tenant_id);
                b.push_bind(received_at.timestamp_micros());
                b.push_bind(&event.os_name);
            });
            let result = qb.build().execute(storage.pool()).await?;
            total += result.rows_affected();
        }
        Ok(total)
    }

    async fn ingest_telemetry_error(
        &self,
        error_type: &str,
        message: &str,
        stack_trace: Option<&str>,
        device_id: &str,
        os_name: &str,
        os_version: &str,
        app_version: &str,
        sdk_version: &str,
        tenant_id: &str,
        instance_id: Option<&str>,
        sequence_name: Option<&str>,
    ) -> Result<(), StorageError> {
        let storage = self;
        let _stack_trace = stack_trace;
        let _device_id = device_id;
        let _os_name = os_name;
        let _os_version = os_version;
        let _app_version = app_version;
        let _sdk_version = sdk_version;

        let payload = serde_json::json!({
            "error_type": error_type,
            "message": message,
            "instance_id": instance_id,
            "sequence_name": sequence_name,
            "tenant_id": tenant_id,
        });
        let received_at = Utc::now();
        sqlx::query(
            "INSERT INTO telemetry_events (event_type, payload, created_at, received_at,
            dashboard_tenant_id, dashboard_received_at_us, dashboard_is_error)
         VALUES (?1, ?2, ?3, ?3, ?4, ?5, 1)",
        )
        .bind("InstanceFailed")
        .bind(payload.to_string())
        .bind(received_at.to_rfc3339())
        .bind(tenant_id)
        .bind(received_at.timestamp_micros())
        .execute(storage.pool())
        .await?;
        Ok(())
    }

    async fn query_telemetry_dashboard(
        &self,
        query_type: &str,
        tenant_id: &str,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> Result<Vec<(String, i64)>, StorageError> {
        let storage = self;

        let (event_type, dimension_path, is_error) = match query_type {
            "sync_completed_versions" => (Some("SyncCompleted"), Some("$.version"), false),
            "error_rate_per_sequence" => (None, Some("$.sequence_name"), true),
            "top_failing_steps" => (Some("InstanceFailed"), Some("$.step_name"), false),
            "device_os_breakdown" => (None, None, false),
            _ => return Ok(Vec::new()),
        };

        let rows = sqlx::query_as(
            r"WITH dimensions AS (
            SELECT CASE
                WHEN ?6 IS NULL THEN dashboard_os_name
                WHEN json_valid(payload) THEN CASE json_type(payload, ?6)
                    WHEN 'null' THEN NULL
                    WHEN 'text' THEN json_extract(payload, ?6)
                    ELSE payload -> ?6
                END
            END AS dimension
            FROM telemetry_events
            WHERE dashboard_tenant_id = ?1 AND dashboard_received_at_us BETWEEN ?2 AND ?3
              AND dashboard_is_error = ?4 AND (?5 IS NULL OR event_type = ?5)
         )
         SELECT COALESCE(dimension, 'unknown'), COUNT(*) AS count
         FROM dimensions GROUP BY dimension ORDER BY count DESC, dimension LIMIT 50",
        )
        .bind(tenant_id)
        .bind(start.timestamp_micros())
        .bind(end.timestamp_micros())
        .bind(is_error)
        .bind(event_type)
        .bind(dimension_path)
        .fetch_all(storage.pool())
        .await?;
        Ok(rows)
    }

    async fn delete_old_telemetry_events(
        &self,
        older_than: DateTime<Utc>,
        limit: u32,
    ) -> Result<u64, StorageError> {
        let storage = self;

        let result = sqlx::query(
            "DELETE FROM telemetry_events WHERE id IN (
            SELECT id FROM telemetry_events WHERE created_at < ?1 LIMIT ?2
        )",
        )
        .bind(older_than.to_rfc3339())
        .bind(limit)
        .execute(storage.pool())
        .await?;
        Ok(result.rows_affected())
    }
}
