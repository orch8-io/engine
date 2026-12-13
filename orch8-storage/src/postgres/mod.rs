// Postgres uses i32 for integer columns; our domain types use u32.
// The values are always small enough that wrapping/sign-loss cannot occur.
#![allow(clippy::cast_possible_wrap, clippy::cast_sign_loss)]

mod ai;
mod alert_rules;
mod api_keys;
mod approval_tokens;
mod audit;
mod await_records;
mod breaker_order;
mod capsule_activation;
mod capsule_export;
mod capsule_source_snapshot;
mod checkpoints;
mod circuit_breakers;
mod claimed_writes;
mod cluster;
mod compensation_start;
mod continuity;
mod credentials;
mod cron;
mod deadlines;
mod delegation_claim_contexts;
mod delegation_claims;
mod delegation_definitions;
mod delegation_inputs;
mod delegation_publication;
mod effect_attempt;
mod effect_dispatch;
mod effect_receipts;
mod effect_resolution;
mod events;
mod evidence;
mod execution_tree;
mod externalized;
mod externalized_snapshot;
mod federation;
mod flat_step;
mod instance_tx;
mod instances;
mod json_encoding;
mod kv_state;
mod legacy_worker_checkpoint;
mod local_migration;
mod misc;
mod mobile_access;
mod mobile_sync;
mod outputs;
mod ownership_parking;
mod placement;
mod plugins;
mod pools;
mod portable_effects;
mod progress_shares;
mod publication_locks;
mod push_outbox;
mod queue_dispatch;
mod queue_routing;
mod rate_limits;
mod release_activation;
mod releases;
mod resources;
mod restore;
mod rollback;
mod rows;
mod sequences;
mod sessions;
mod signals;
mod step_counter;
mod step_logs;
mod telemetry;
mod tenancy;
mod terminal;
mod triggers;
mod wasm_gc;
mod webhook_deliveries;
mod webhook_outbox;
mod worker_admission;
mod worker_callbacks;
mod worker_claim;
mod worker_claim_candidates;
mod worker_commands;
mod worker_dispatch;
mod worker_inventory;
mod worker_invocations;
mod worker_outcome;
mod worker_reconciliation;
mod worker_reports;
mod worker_resolution;
mod worker_resolution_application;
mod worker_version_pins;
mod workers;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use sqlx::PgPool;

use uuid::Uuid;

use orch8_types::error::StorageError;

use orch8_types::execution::ExecutionNode;

use orch8_types::ids::BlockId;
use orch8_types::ids::InstanceId;
use orch8_types::ids::TenantId;

/// Rows per statement for maintenance DELETE/UPDATEs that loop until done
/// (L4-12 / L4-15): small enough to stay far below `statement_timeout` and
/// keep row locks short, large enough to drain a backlog quickly.
pub(crate) const BULK_STATEMENT_BATCH: i64 = 5_000;

/// Upper bound on batches one bounded-retention call issues (D-02). A long
/// outage can leave millions of expired rows; a single call deletes at most
/// `BULK_MAX_BATCHES * BULK_STATEMENT_BATCH` of them (or stops at
/// [`BULK_TIME_BUDGET`]) and the next periodic tick continues.
pub(crate) const BULK_MAX_BATCHES: u32 = 40;

/// Wall-clock budget for one bounded-retention call (D-02).
pub(crate) const BULK_TIME_BUDGET: std::time::Duration = std::time::Duration::from_secs(20);

/// Delete rows older than `cutoff` in `BULK_STATEMENT_BATCH`-row statements
/// until a short batch, [`BULK_MAX_BATCHES`] batches, or [`BULK_TIME_BUDGET`].
/// `sql` takes the cutoff as `$1` and the batch size as `$2`. Returns the
/// rows deleted by this call.
pub(crate) async fn bulk_delete_before(
    pool: &sqlx::PgPool,
    sql: &'static str,
    cutoff: DateTime<Utc>,
) -> Result<u64, StorageError> {
    let started = std::time::Instant::now();
    let mut total = 0;
    for _ in 0..BULK_MAX_BATCHES {
        let deleted = sqlx::query(sql)
            .bind(cutoff)
            .bind(BULK_STATEMENT_BATCH)
            .execute(pool)
            .await?
            .rows_affected();
        total += deleted;
        if deleted < BULK_STATEMENT_BATCH.unsigned_abs() || started.elapsed() >= BULK_TIME_BUDGET {
            break;
        }
    }
    Ok(total)
}

#[derive(Clone)]
enum ConnectionMode {
    Runtime,
    ReadSnapshot(std::sync::Arc<std::sync::atomic::AtomicBool>),
}

pub struct PostgresStorage {
    pub(crate) pool: PgPool,
    /// Optional durable artifact backend (local FS / S3). `None` → artifact
    /// methods return `Unsupported`.
    artifact_store: Option<std::sync::Arc<crate::artifacts::ObjectArtifactStore>>,
}

static MIGRATIONS: sqlx::migrate::Migrator = sqlx::migrate!("../migrations");

impl PostgresStorage {
    /// Attach a durable artifact backend (builder-style).
    #[must_use]
    pub fn with_artifact_store(
        mut self,
        store: std::sync::Arc<crate::artifacts::ObjectArtifactStore>,
    ) -> Self {
        self.artifact_store = Some(store);
        self
    }

    pub async fn new(
        database_url: &str,
        max_connections: u32,
        search_path: Option<&str>,
    ) -> Result<Self, StorageError> {
        Self::with_min_connections(database_url, max_connections, 2, search_path).await
    }

    #[allow(unknown_lints, clippy::duration_suboptimal_units)]
    pub async fn with_min_connections(
        database_url: &str,
        max_connections: u32,
        min_connections: u32,
        search_path: Option<&str>,
    ) -> Result<Self, StorageError> {
        Self::connect(
            database_url,
            max_connections,
            min_connections,
            search_path,
            ConnectionMode::Runtime,
        )
        .await
    }

    /// Read a logical backup through one read-only, repeatable-read transaction.
    ///
    /// All reads share the initial view across pool acquisitions. Losing that
    /// connection fails subsequent reads; replacement connections are rejected
    /// so a backup cannot silently switch snapshots. Drop/close the storage to
    /// release its transaction. Normal statement and idle-transaction guards
    /// remain active. This storage is intended exclusively for backup reads.
    pub async fn read_snapshot(
        database_url: &str,
        search_path: Option<&str>,
    ) -> Result<Self, StorageError> {
        Self::connect(
            database_url,
            1,
            1,
            search_path,
            ConnectionMode::ReadSnapshot(std::sync::Arc::new(std::sync::atomic::AtomicBool::new(
                false,
            ))),
        )
        .await
    }

    #[allow(unknown_lints, clippy::duration_suboptimal_units)]
    async fn connect(
        database_url: &str,
        max_connections: u32,
        min_connections: u32,
        search_path: Option<&str>,
        mode: ConnectionMode,
    ) -> Result<Self, StorageError> {
        // Validate the schema name up-front (before moving it into the
        // after_connect closure) so an injection attempt fails fast.
        let search_path_value = match search_path {
            Some(schema) => {
                if !schema
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '_')
                {
                    return Err(StorageError::Connection(format!(
                        "Invalid search_path schema name: {schema}"
                    )));
                }
                Some(format!("\"{schema}\", public"))
            }
            None => None,
        };

        let read_snapshot = matches!(mode, ConnectionMode::ReadSnapshot(_));
        let pool_opts = sqlx::postgres::PgPoolOptions::new()
            .max_connections(max_connections)
            .min_connections(min_connections)
            .acquire_timeout(std::time::Duration::from_secs(10))
            .idle_timeout(std::time::Duration::from_secs(300))
            // Recycle connections periodically so a connection that survived a
            // failover (or drifted server-side) can't be pinned forever.
            .max_lifetime(std::time::Duration::from_secs(1800))
            // Server-side guards run on EVERY connection, whether or not a
            // custom search_path is configured: a single hung statement or an
            // abandoned open transaction must not pin a pool slot indefinitely
            // and starve the scheduler tick loop.
            .after_connect(move |conn, _meta| {
                let search_path_value = search_path_value.clone();
                let mode = mode.clone();
                Box::pin(async move {
                    if let ConnectionMode::ReadSnapshot(used) = &mode
                        && used.swap(true, std::sync::atomic::Ordering::AcqRel)
                    {
                        return Err(sqlx::Error::Protocol(
                            "backup snapshot connection was lost; refusing a replacement view"
                                .into(),
                        ));
                    }
                    sqlx::query("SET statement_timeout = '30s'")
                        .execute(&mut *conn)
                        .await?;
                    sqlx::query("SET idle_in_transaction_session_timeout = '60s'")
                        .execute(&mut *conn)
                        .await?;
                    sqlx::query("SET orch8.writer_protocol = '1'")
                        .execute(&mut *conn)
                        .await?;
                    sqlx::query("SET application_name = 'orch8-writer-v1'")
                        .execute(&mut *conn)
                        .await?;
                    sqlx::query("SET orch8.native_json_protocol = 'json_text_v1'")
                        .execute(&mut *conn)
                        .await?;
                    sqlx::query("SET orch8.worker_claim_protocol = 'epoch_v1'")
                        .execute(&mut *conn)
                        .await?;
                    if let Some(sp) = search_path_value {
                        sqlx::query("SELECT set_config('search_path', $1, false)")
                            .bind(&sp)
                            .execute(&mut *conn)
                            .await?;
                    }
                    if matches!(mode, ConnectionMode::ReadSnapshot(_)) {
                        use sqlx::SqlSafeStr as _;
                        use sqlx_core::transaction::TransactionManager as _;
                        // Track the transaction in SQLx without an RAII handle
                        // that would roll it back as this callback returns.
                        // The dedicated pool owns it until the socket closes.
                        sqlx::postgres::PgTransactionManager::begin(
                            conn,
                            Some("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY".into_sql_str()),
                        )
                        .await?;
                    }
                    Ok(())
                })
            });
        let pool_opts = if read_snapshot {
            pool_opts
                // Recycling must never turn a long backup into a new view.
                .idle_timeout(None)
                .max_lifetime(None)
                .before_acquire(|conn, _meta| Box::pin(async move {
                    use sqlx::Connection as _;
                    // A caller must not end the transaction and continue as
                    // an ordinary autocommit reader on the same connection.
                    if !conn.is_in_transaction() {
                        return Ok(false);
                    }
                    let intact: bool = sqlx::query_scalar("SELECT current_setting('transaction_isolation') = 'repeatable read' AND current_setting('transaction_read_only') = 'on'")
                        .fetch_one(conn).await?;
                    Ok(intact)
                }))
        } else {
            pool_opts
        };

        let pool = pool_opts
            .connect(database_url)
            .await
            .map_err(|e| StorageError::Connection(e.to_string()))?;

        Ok(Self {
            pool,
            artifact_store: None,
        })
    }

    pub const fn pool(&self) -> &PgPool {
        &self.pool
    }

    pub async fn run_migrations(&self) -> Result<(), StorageError> {
        // Pool connections carry the 30s `statement_timeout` /
        // 60s `idle_in_transaction_session_timeout` guards, which a migration
        // on a large table (index build, backfill) or the wait on the
        // migration advisory lock can legitimately exceed. Run on a dedicated
        // connection with the guards lifted, and detach it afterwards so the
        // relaxed session never returns to the pool.
        let mut conn = self.pool.acquire().await?.detach();
        sqlx::query("SET statement_timeout = 0")
            .execute(&mut conn)
            .await?;
        sqlx::query("SET idle_in_transaction_session_timeout = 0")
            .execute(&mut conn)
            .await?;
        let fresh_schema: bool = sqlx::query_scalar("SELECT NOT EXISTS(SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=current_schema() AND c.relname='task_instances' AND c.relkind='r')")
            .fetch_one(&mut conn).await?;
        sqlx::query("SELECT set_config('orch8.release_fresh_schema',$1,false)")
            .bind(if fresh_schema { "1" } else { "0" })
            .execute(&mut conn)
            .await?;
        migration_preflight(&mut conn).await;
        // `run_direct` rather than `run(&mut conn)`: the `Acquire<'a>` bound on
        // `run` makes every future that (transitively) awaits this one fail
        // the "`Acquire` is not general enough" Send check — e.g. the axum
        // handlers that build an engine. Same behaviour (lock, apply, unlock).
        MIGRATIONS
            .run_direct(None, &mut conn, false)
            .await
            .map_err(|e| StorageError::Migration(e.to_string()))?;
        Ok(())
    }
}

/// Row estimate above which the lock-heavy migrations 103-105 are flagged.
const HEAVY_MIGRATION_ROWS: i64 = 1_000_000;

/// Warnings for pending lock-heavy migrations on a large install. Migrations
/// 103-105 build plain (non-`CONCURRENTLY`) indexes on `task_instances` /
/// `worker_tasks`, backfill `worker_tasks.tenant_id` in one transaction, and
/// drop an index under an exclusive lock. They cannot be edited once
/// released (checksums), so operators are told to pre-create the indexes
/// online instead (statements are in each migration's header comment).
fn heavy_migration_warnings(
    max_applied: i64,
    task_instances_rows: i64,
    worker_tasks_rows: i64,
) -> Vec<String> {
    let mut out = Vec::new();
    if max_applied < 103 && worker_tasks_rows >= HEAVY_MIGRATION_ROWS {
        out.push(format!(
            "migration 103 will backfill worker_tasks.tenant_id in a single transaction and build indexes on ~{worker_tasks_rows} rows; pre-create the indexes with CREATE INDEX CONCURRENTLY (see migrations/103 header) and consider upgrading in a low-traffic window"
        ));
    }
    if max_applied < 105 && task_instances_rows >= HEAVY_MIGRATION_ROWS {
        out.push(format!(
            "migrations 104/105 will build three indexes on task_instances (~{task_instances_rows} rows) and drop idx_instances_idempotency under a short exclusive lock; pre-create the indexes with CREATE INDEX CONCURRENTLY (see migrations/104 header)"
        ));
    }
    out
}

/// Best-effort, read-only check run before migrating: warn about pending
/// lock-heavy migrations on large tables. Never fails the migration.
async fn migration_preflight(conn: &mut sqlx::PgConnection) {
    let applied: Result<Option<i64>, _> =
        sqlx::query_scalar("SELECT MAX(version) FROM _sqlx_migrations WHERE success")
            .fetch_one(&mut *conn)
            .await;
    let Ok(Some(max_applied)) = applied else {
        return; // fresh database (no tracking table / nothing applied)
    };
    let mut rows = [0_i64; 2];
    for (slot, table) in ["task_instances", "worker_tasks"].into_iter().enumerate() {
        rows[slot] = sqlx::query_scalar::<_, i64>(
            "SELECT COALESCE(reltuples, 0)::bigint FROM pg_class WHERE oid = to_regclass($1)",
        )
        .bind(table)
        .fetch_optional(&mut *conn)
        .await
        .ok()
        .flatten()
        .unwrap_or(0);
    }
    for warning in heavy_migration_warnings(max_applied, rows[0], rows[1]) {
        tracing::warn!("{warning}");
    }
}

// ============================================================================
// Sub-trait 1: SequenceStore
// ============================================================================

mod sequence_store;

// ============================================================================
// Sub-trait 2: InstanceStore
// ============================================================================

mod instance_store;

// ============================================================================
// Sub-trait 3: ExecutionTreeStore
// ============================================================================

mod execution_tree_store;

// ============================================================================
// Sub-trait 4: OutputStore
// ============================================================================

mod output_store;

// ============================================================================
// Sub-trait 5: SignalStore
// ============================================================================

mod signal_store;

// ============================================================================
// Sub-trait 6: WorkerStore
// ============================================================================

mod worker_store;

// ============================================================================
// Sub-trait 7: SchedulingStore
// ============================================================================

mod scheduling_store;

// ============================================================================
// Sub-trait 8: AdminStore
// ============================================================================

mod admin_store;

// TelemetryStore is implemented in telemetry.rs
// ============================================================================
// Sub-trait 10: ResourceStore
// ============================================================================

// ResourceStore is implemented in resources.rs

// MobileSyncStore is implemented in mobile_sync.rs

/// Finish before returning: dropping a transaction only queues its rollback.
async fn finish_transaction<T>(
    tx: sqlx::Transaction<'_, sqlx::Postgres>,
    result: Result<T, StorageError>,
) -> Result<T, StorageError> {
    match result {
        Ok(value) => {
            tx.commit().await?;
            Ok(value)
        }
        Err(error) => {
            let _ = tx.rollback().await;
            Err(error)
        }
    }
}

#[cfg(test)]
mod migration_preflight_tests {
    use super::*;

    #[test]
    fn large_tables_with_pending_heavy_migrations_warn() {
        let w = heavy_migration_warnings(102, 5_000_000, 5_000_000);
        assert_eq!(w.len(), 2);
        assert!(w[0].contains("migration 103") && w[1].contains("104/105"));
    }

    #[test]
    fn heavy_migration_threshold_and_pending_decisions_are_table_specific() {
        let threshold = HEAVY_MIGRATION_ROWS;
        assert!(heavy_migration_warnings(102, threshold - 1, threshold - 1).is_empty());
        let worker = heavy_migration_warnings(102, 0, threshold);
        assert_eq!(worker.len(), 1);
        assert!(worker[0].contains("migration 103"));
        assert!(worker[0].contains("CREATE INDEX CONCURRENTLY"));
        assert!(heavy_migration_warnings(103, 0, threshold).is_empty());
        for applied in [102, 103, 104] {
            let instance = heavy_migration_warnings(applied, threshold, 0);
            assert_eq!(instance.len(), 1);
            assert!(instance[0].contains("104/105"));
            assert!(instance[0].contains("exclusive lock"));
        }
        assert!(heavy_migration_warnings(105, threshold, threshold).is_empty());
    }

    #[test]
    fn small_or_already_migrated_installs_stay_quiet() {
        assert!(heavy_migration_warnings(102, 1000, 1000).is_empty());
        assert!(heavy_migration_warnings(111, 9_000_000, 9_000_000).is_empty());
        assert_eq!(heavy_migration_warnings(103, 9_000_000, 9_000_000).len(), 1);
    }
}
