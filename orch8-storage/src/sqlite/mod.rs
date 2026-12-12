//! SQLite implementation of `StorageBackend`.
//!
//! Supports both in-memory (for testing) and file-backed (for standalone deploys).
//!
//! Usage:
//! ```rust,no_run
//! use orch8_storage::sqlite::SqliteStorage;
//!
//! # async fn example() {
//! // In-memory (testing):
//! let storage = SqliteStorage::in_memory().await.unwrap();
//!
//! // File-backed (standalone):
//! let storage = SqliteStorage::file("./orch8.db").await.unwrap();
//! # }
//! ```
#![allow(
    clippy::cast_possible_wrap,
    clippy::cast_sign_loss,
    clippy::cast_possible_truncation,
    clippy::cast_lossless,
    clippy::too_many_lines,
    clippy::wildcard_imports,
    clippy::doc_markdown,
    clippy::format_push_string,
    clippy::option_if_let_else
)]

mod compensation_start;
mod mobile_access;
pub use mobile_access::{CATALOG_NATIVE_IDENTITY_SQL, LEGACY_MOBILE_OWNER_SQL};

mod ai;
mod alert_rules;
mod api_keys;
mod approval_tokens;
mod audit;
mod capsule_activation;
mod capsule_export;
mod capsule_source_snapshot;
mod checkpoints;
mod circuit_breakers;
mod claimed_writes;
mod cluster;
mod continuity;
mod credentials;
mod cron;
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
mod file_path;
mod helpers;

#[doc(hidden)]
pub use file_path::resolve_sqlite_database_path;
mod instances;
mod kv_state;
mod local_migration;
mod maintenance;
pub use maintenance::{MaintenanceReport, maintain_file};
mod memory;
mod misc;
mod mobile_execution;
mod mobile_sync;
mod outputs;
mod ownership;
mod placement;
mod plugins;
mod pools;
mod portable_effects;
mod progress_shares;
mod push_outbox;
mod queue_dispatch;
mod queue_routing;
mod rate_limits;
mod releases;
mod schema_reconciliation;
pub use schema_reconciliation::{
    SchemaChange, SchemaReconciliation, copy_snapshot, reconcile_file_schema,
};
mod restore;
mod rollback;
mod schema;
mod sequences;
mod sessions;
mod signals;
mod step_logs;
mod telemetry;
mod tenancy;
mod triggers;
mod wasm_gc;
mod webhook_deliveries;
mod webhook_outbox;
mod worker_admission;
mod worker_callbacks;
mod worker_claim;
mod worker_commands;
mod worker_dispatch;
mod worker_inventory;
mod worker_invocations;
mod worker_outcome;
mod worker_reconciliation;
mod worker_resolution;
mod worker_resolution_application;
mod worker_version_pins;
mod workers;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use sqlx::AssertSqlSafe;
use sqlx::Row;
use sqlx::SqlitePool;
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use std::str::FromStr;
use std::time::Duration;
use uuid::Uuid;

use orch8_types::cron::CronSchedule;
use orch8_types::error::StorageError;
use orch8_types::execution::{ExecutionNode, NodeState};
use orch8_types::filter::{InstanceFilter, Pagination};
use orch8_types::ids::{
    BlockId, ExecutionNodeId, InstanceId, Namespace, ResourceKey, SequenceId, TenantId,
};
use orch8_types::instance::{InstanceState, TaskInstance};
use orch8_types::output::BlockOutput;
use orch8_types::rate_limit::{RateLimit, RateLimitCheck};
use orch8_types::sequence::SequenceDefinition;
use orch8_types::signal::Signal;
use orch8_types::worker::{WorkerClaim, WorkerTask, WorkerTaskAttemptEvent};

/// One column's shape as reported by `PRAGMA table_info`, used by the additive
/// column reconcile in [`SqliteStorage::create_tables`].
struct ColumnDef {
    name: String,
    col_type: String,
    notnull: bool,
    dflt_value: Option<String>,
}

/// Read `PRAGMA table_info(<table>)` for `table` on `pool`. `table` must be a
/// trusted identifier (validated `[A-Za-z0-9_]`) — PRAGMA does not accept bind
/// parameters, so it is interpolated directly.
async fn column_defs(pool: &SqlitePool, table: &str) -> Result<Vec<ColumnDef>, StorageError> {
    let rows = sqlx::query(AssertSqlSafe(format!("PRAGMA table_info({table})")))
        .fetch_all(pool)
        .await?;
    Ok(rows
        .iter()
        .map(|r| ColumnDef {
            name: r.get::<String, _>("name"),
            col_type: r.get::<String, _>("type"),
            notnull: r.get::<i64, _>("notnull") != 0,
            dflt_value: r.get::<Option<String>, _>("dflt_value"),
        })
        .collect())
}

/// Schema version bundled with this binary and recorded in the
/// `schema_versions` table on boot (`orch8 upgrade --check` compares them).
pub const BUNDLED_SCHEMA_VERSION: i64 = schema::SCHEMA_VERSION;

/// SQLite storage backend. Supports in-memory (testing) and file-backed (standalone).
pub struct SqliteStorage {
    recovery_owner: std::sync::Arc<std::sync::Mutex<Option<std::sync::Arc<ownership::Owner>>>>,
    closing: std::sync::Mutex<Option<tokio::sync::watch::Receiver<bool>>>,
    memory_database: Option<std::sync::Arc<memory::MemoryDatabase>>,
    pub(crate) pool: SqlitePool,
    execution_tree_clock: orch8_types::clock::SharedClock,
    /// Optional durable artifact backend (local FS / S3). `None` → artifact
    /// methods return `Unsupported`.
    artifact_store: Option<std::sync::Arc<crate::artifacts::ObjectArtifactStore>>,
}

/// File-backed databases give freed space back (L1-18):
/// `auto_vacuum = INCREMENTAL` lets the GC's `compact_storage` return free
/// pages to the OS, and `journal_size_limit` shrinks the WAL after a burst.
/// `auto_vacuum` only takes effect on a database created with it — an
/// existing file keeps its mode until a one-off `VACUUM` (run offline, e.g.
/// `sqlite3 orch8.db 'PRAGMA auto_vacuum=INCREMENTAL; VACUUM;'`).
fn space_reclaiming(opts: SqliteConnectOptions) -> SqliteConnectOptions {
    opts.auto_vacuum(sqlx::sqlite::SqliteAutoVacuum::Incremental)
        .pragma("journal_size_limit", "67108864")
}

/// Pool options shared by every SQLite constructor.
///
/// `begin_immediate` hands the `BEGIN IMMEDIATE` to the connection's worker
/// thread. If the calling future is dropped after that command is queued
/// (client disconnect, timeout) the transaction still opens, but no
/// `Transaction` exists to roll it back, so the connection would return to the
/// pool inside a transaction and every later `begin_with` on it fails with
/// "attempted to call begin_with at non-zero transaction depth" (permanently,
/// on a single-connection in-memory pool). Settle the worker queue on release
/// and roll back whatever was left open.
fn pool_options(max_connections: u32) -> SqlitePoolOptions {
    use sqlx::Connection as _;
    // sqlx 0.9 stopped re-exporting the trait from the facade crate.
    use sqlx_core::transaction::TransactionManager as _;
    SqlitePoolOptions::new()
        .max_connections(max_connections)
        .after_release(|conn, _meta| {
            Box::pin(async move {
                // Queue behind any in-flight BEGIN before reading the depth.
                conn.ping().await?;
                while conn.is_in_transaction() {
                    <sqlx::Sqlite as sqlx::Database>::TransactionManager::rollback(conn).await?;
                }
                Ok(true)
            })
        })
}

impl SqliteStorage {
    /// Access the underlying `SqlitePool`.
    pub fn pool(&self) -> &SqlitePool {
        &self.pool
    }

    /// Called by the mobile adapter after it serializes account retirement in
    /// this transaction. Clears only that account's source retry payloads and
    /// retains ownership fences plus durable artifact cleanup tombstones.
    pub async fn retire_mobile_capsule_cuts_in_transaction(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        account_id: &str,
    ) -> Result<(), StorageError> {
        let tenant = TenantId::new(format!("mobile-account-{account_id}"))
            .map_err(StorageError::Constraint)?;
        capsule_export::retire(tx, &tenant, None).await
    }

    /// Insert using an adapter-owned transaction, so ownership records and the
    /// engine definition commit together. Uses the normal sequence encoding.
    /// The adapter must enforce its authorization/ownership boundary.
    pub async fn create_sequence_in_transaction(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        seq: &SequenceDefinition,
    ) -> Result<(), StorageError> {
        sequences::create_on(tx, seq).await
    }

    /// Insert an instance in an adapter-owned transaction using canonical
    /// encoding. The adapter must enforce authorization and admission limits.
    pub async fn create_instance_in_transaction(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        instance: &TaskInstance,
    ) -> Result<(), StorageError> {
        instances::bind_instance_insert(sqlx::query(instances::INSTANCE_INSERT_SQL), instance)?
            .execute(&mut **tx)
            .await?;
        Ok(())
    }

    /// Read an instance in an adapter-owned ownership/admission transaction.
    pub async fn get_instance_in_transaction(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        id: InstanceId,
    ) -> Result<Option<TaskInstance>, StorageError> {
        instances::get_on(tx, id).await
    }

    /// Read within the same snapshot as an adapter's ownership checks.
    pub async fn get_sequence_in_transaction(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        id: SequenceId,
    ) -> Result<Option<SequenceDefinition>, StorageError> {
        sequences::get_on(tx, id).await
    }

    /// Purge using the normal nonterminal-instance guard and dependent-row
    /// cleanup, in the same transaction as an adapter's ownership checks.
    pub async fn delete_sequence_in_transaction(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        id: SequenceId,
    ) -> Result<(), StorageError> {
        sequences::delete_on(tx, id).await
    }

    /// Attach a durable artifact backend. Builder-style; call before boxing as
    /// `Arc<dyn StorageBackend>`.
    #[must_use]
    pub fn with_artifact_store(
        mut self,
        store: std::sync::Arc<crate::artifacts::ObjectArtifactStore>,
    ) -> Self {
        self.artifact_store = Some(store);
        self
    }

    /// Set the clock for execution node transitions. An in-memory contract
    /// sandbox shares this clock with its scheduler so timeouts can replay.
    #[must_use]
    pub fn with_execution_tree_clock(mut self, clock: orch8_types::clock::SharedClock) -> Self {
        self.execution_tree_clock = clock;
        self
    }

    /// Create a new in-memory SQLite storage with all tables.
    pub async fn in_memory() -> Result<Self, StorageError> {
        let opts = SqliteConnectOptions::from_str("sqlite::memory:")
            .map_err(|e| StorageError::Connection(e.to_string()))?
            .create_if_missing(true)
            // FK enforcement is off by default in SQLite. We need it on so
            // `ON DELETE CASCADE` on externalized_state.instance_id actually
            // fires when a task_instances row is deleted. Must match file mode.
            .foreign_keys(true);

        let (pool, memory_database) =
            memory::connect(pool_options(1), opts, "sqlite::memory:").await?;

        let storage = Self {
            recovery_owner: std::sync::Arc::new(std::sync::Mutex::new(None)),
            closing: std::sync::Mutex::new(None),
            memory_database,
            pool,
            artifact_store: None,
            execution_tree_clock: orch8_types::clock::SharedClock::default(),
        };
        storage.create_tables().await?;
        Ok(storage)
    }

    /// Create a file-backed SQLite storage with WAL mode for concurrent reads.
    pub async fn file(path: &str) -> Result<Self, StorageError> {
        Self::file_tuned(path, 8, Duration::from_secs(5)).await
    }

    /// Open a SQLite file with an explicit pool size and lock wait budget.
    pub async fn file_tuned(
        path: &str,
        max_connections: u32,
        busy_timeout: Duration,
    ) -> Result<Self, StorageError> {
        Self::open_tuned(path, max_connections, busy_timeout, false).await
    }

    /// Open server storage and acquire exclusive recovery authority before boot.
    pub async fn file_server_owned(
        path: &str,
        max_connections: u32,
        busy_timeout: Duration,
    ) -> Result<Self, StorageError> {
        Self::open_tuned(path, max_connections, busy_timeout, true).await
    }

    async fn open_tuned(
        path: &str,
        max_connections: u32,
        busy_timeout: Duration,
        owned: bool,
    ) -> Result<Self, StorageError> {
        if max_connections == 0 || !(1..=2_147_483_647).contains(&busy_timeout.as_millis()) {
            return Err(StorageError::Connection(
                "invalid SQLite pool size or busy timeout".into(),
            ));
        }
        let uri = if path.starts_with("sqlite:") {
            path.to_owned()
        } else {
            format!("sqlite:{path}")
        };
        let opts = SqliteConnectOptions::from_str(&uri)
            .map_err(|e| StorageError::Connection(e.to_string()))?;
        Self::file_with_options(opts, &uri, max_connections, busy_timeout, owned).await
    }

    /// Open a literal filesystem path. Unlike `file`, URI parameters and
    /// percent escapes in a filename do not select another database.
    pub async fn file_path(path: &str) -> Result<Self, StorageError> {
        if path == ":memory:" {
            return Self::in_memory().await;
        }
        let path = std::path::absolute(path)
            .map_err(|error| StorageError::Connection(error.to_string()))?;
        Self::file_with_options(
            SqliteConnectOptions::new().filename(path),
            "",
            8,
            Duration::from_secs(5),
            false,
        )
        .await
    }

    async fn file_with_options(
        opts: SqliteConnectOptions,
        uri: &str,
        max_connections: u32,
        busy_timeout: Duration,
        owned: bool,
    ) -> Result<Self, StorageError> {
        let opts = opts
            .create_if_missing(true)
            .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal)
            .busy_timeout(busy_timeout)
            // FK enforcement is off by default in SQLite. Mirror in_memory().
            .foreign_keys(true);
        let opts = space_reclaiming(opts);

        if owned && !memory::uses_memory(&opts, uri) {
            return Self::open_owned(opts, pool_options(max_connections)).await;
        }

        let (pool, memory_database) =
            memory::connect(pool_options(max_connections), opts, uri).await?;

        let storage = Self {
            recovery_owner: std::sync::Arc::new(std::sync::Mutex::new(None)),
            closing: std::sync::Mutex::new(None),
            memory_database,
            pool,
            artifact_store: None,
            execution_tree_clock: orch8_types::clock::SharedClock::default(),
        };
        storage.create_tables().await?;
        Ok(storage)
    }

    /// Create a file-backed SQLite storage tuned for mobile use.
    ///
    /// Uses WAL journal mode for concurrent reads during writes, 5 connections
    /// (1 writer + 4 reader capacity under WAL), a short idle timeout so burst
    /// readers do not remain resident for SQLx's default 10 minutes, a
    /// 5-second busy timeout, and foreign keys for cascade deletes.
    ///
    /// `synchronous = NORMAL` (OPT-03): in WAL mode this skips the per-commit
    /// WAL fsync (the default FULL fsyncs every transaction), which cuts flash
    /// writes/wakeups on a phone. Durability trade-off: the database can never
    /// be corrupted, but after an OS crash or power loss the last few committed
    /// transactions may be rolled back (an app crash alone loses nothing,
    /// because the WAL is in the OS page cache). The mobile engine already
    /// tolerates this: server commands are redelivered, claims are journaled
    /// idempotently, and sync cursors only move forward after success.
    pub async fn file_mobile(path: &str) -> Result<Self, StorageError> {
        let uri = format!("sqlite:{path}");
        let opts = SqliteConnectOptions::from_str(&uri)
            .map_err(|e| StorageError::Connection(e.to_string()))?
            .create_if_missing(true)
            .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal)
            .synchronous(sqlx::sqlite::SqliteSynchronous::Normal)
            .busy_timeout(Duration::from_secs(5))
            .foreign_keys(true);
        let opts = space_reclaiming(opts);

        let (pool, memory_database) = memory::connect(
            pool_options(5).idle_timeout(Duration::from_secs(30)),
            opts,
            &uri,
        )
        .await?;

        let storage = Self {
            recovery_owner: std::sync::Arc::new(std::sync::Mutex::new(None)),
            closing: std::sync::Mutex::new(None),
            memory_database,
            pool,
            artifact_store: None,
            execution_tree_clock: orch8_types::clock::SharedClock::default(),
        };
        storage.create_tables().await?;
        Ok(storage)
    }

    /// Acquire exclusive mobile recovery authority before migrations or recovery.
    /// Raw administrative pools can still inspect the database; every executor
    /// must participate in the same stable `.orch8-owner` lock protocol.
    pub async fn file_mobile_owned(path: &str) -> Result<Self, StorageError> {
        if path == ":memory:" {
            return Self::file_mobile(path).await;
        }
        let opts = space_reclaiming(
            SqliteConnectOptions::new()
                .filename(path)
                .create_if_missing(true)
                .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal)
                .synchronous(sqlx::sqlite::SqliteSynchronous::Normal)
                .busy_timeout(Duration::from_secs(5))
                .foreign_keys(true),
        );
        Self::open_owned(opts, pool_options(5).idle_timeout(Duration::from_secs(30))).await
    }

    async fn open_owned(
        opts: SqliteConnectOptions,
        pool: SqlitePoolOptions,
    ) -> Result<Self, StorageError> {
        let storage = Self::open_owned_unreconciled(opts, pool).await?;
        storage.create_tables().await?;
        Ok(storage)
    }

    async fn open_owned_unreconciled(
        opts: SqliteConnectOptions,
        pool: SqlitePoolOptions,
    ) -> Result<Self, StorageError> {
        let path = opts.get_filename().to_str().ok_or_else(|| {
            StorageError::Unsupported("database filename must be valid UTF-8".into())
        })?;
        let (canonical, owner) = ownership::Owner::acquire(path)?;
        let weak = std::sync::Arc::downgrade(&owner);
        let pool = pool
            .after_connect(move |connection, _| {
                let owner = weak.upgrade();
                Box::pin(async move {
                    let owner = owner.ok_or_else(|| {
                        sqlx::Error::Protocol("SQLite database ownership is retired".into())
                    })?;
                    // SQLx SQLite workers can outlive a cancelled async caller.
                    // A native connection-owned destructor is the final barrier:
                    // this private, ordinary string collation pins the OS lease
                    // until SQLite actually closes the physical connection. The
                    // options retain only Weak, so a closed pool cannot keep the
                    // lease merely because old host objects retain pool aliases.
                    connection.lock_handle().await?.create_collation(
                        "__orch8_recovery_owner",
                        move |left, right| {
                            let _lease = &owner;
                            left.cmp(right)
                        },
                    )?;
                    Ok(())
                })
            })
            .connect_with(opts.filename(canonical))
            .await?;
        Ok(Self {
            pool,
            artifact_store: None,
            execution_tree_clock: orch8_types::clock::SharedClock::default(),
            recovery_owner: std::sync::Arc::new(std::sync::Mutex::new(Some(owner))),
            closing: std::sync::Mutex::new(None),
            memory_database: None,
        })
    }

    /// Close every pool alias before relinquishing logical recovery ownership.
    /// Connection-owned leases still protect any physical SQLite worker that
    /// has not actually closed after observer cancellation/runtime teardown.
    pub async fn close(&self) {
        let mut observer = {
            let mut closing = self
                .closing
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(observer) = &*closing {
                observer.clone()
            } else {
                let (completion, observer) = tokio::sync::watch::channel(false);
                let pool = self.pool.clone();
                let owner = self.recovery_owner.clone();
                let memory_database = self.memory_database.clone();
                // One independently owned close per pool. Dropping any waiter
                // cannot cancel draining or its physical ownership barrier.
                tokio::spawn(async move {
                    pool.close().await;
                    if let Some(memory_database) = memory_database {
                        memory_database.close().await;
                    }
                    let retired = owner
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .take();
                    drop(retired);
                    completion.send_replace(true);
                });
                *closing = Some(observer.clone());
                observer
            }
        };
        let _ = observer.wait_for(|done| *done).await;
    }

    async fn create_tables(&self) -> Result<(), StorageError> {
        // `CREATE TABLE IF NOT EXISTS` creates *new* tables but is a no-op on
        // tables that already exist — so a DB created by an older binary never
        // gains columns added since. Phase the bundled schema so an additive
        // column reconcile can run *between* table creation and index creation:
        //   1. tables (IF NOT EXISTS — no-op on existing tables)
        //   2. reconcile: ADD any missing columns (never drop/alter)
        //   3. indexes — which may reference columns only just added in step 2
        // Indexes-before-reconcile would fail on an old DB with "no such column".
        // Strip `--` line comments first: the schema contains `;` inside a
        // comment (e.g. "PRAGMA foreign_keys ON;"), which would otherwise split
        // a statement mid-body. The schema has no string literals containing
        // `--` or `;`, so line-comment stripping + split-on-`;` is safe.
        let sql: String = schema::SCHEMA
            .lines()
            .map(|line| line.split_once("--").map_or(line, |(code, _)| code))
            .collect::<Vec<_>>()
            .join("\n");
        let (table_stmts, index_stmts): (Vec<&str>, Vec<&str>) = sql
            .split(';')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .partition(|s| {
                let upper = s.to_ascii_uppercase();
                !upper.contains("CREATE INDEX") && !upper.contains("CREATE UNIQUE INDEX")
            });

        for stmt in &table_stmts {
            sqlx::query(AssertSqlSafe(*stmt))
                .execute(&self.pool)
                .await
                .map_err(|error| {
                    let heading = stmt.lines().next().unwrap_or("schema statement");
                    StorageError::Query(format!("{heading}: {error}"))
                })?;
        }
        // The generic reconciler preserves neither REFERENCES nor CHECK. This
        // nullable ownership marker needs its FK on upgraded databases too.
        let mut migration = helpers::begin_immediate(&self.pool).await?;
        let columns = sqlx::query("PRAGMA table_info(mobile_catalog_run_requests)")
            .fetch_all(&mut *migration)
            .await?;
        if !columns
            .iter()
            .any(|row| row.get::<String, _>("name") == "archive_receipt_id")
        {
            sqlx::query("ALTER TABLE mobile_catalog_run_requests ADD COLUMN archive_receipt_id TEXT REFERENCES mobile_catalog_run_archives(request_id)")
                .execute(&mut *migration).await?;
        }
        migration.commit().await?;
        self.reconcile_columns().await?;
        queue_dispatch::install_revision_triggers(self).await?;
        plugins::reconcile_tenant_key(self).await?;
        for stmt in &index_stmts {
            if let Err(e) = sqlx::query(AssertSqlSafe(*stmt)).execute(&self.pool).await {
                // `reconcile_columns` deliberately skips a NOT NULL column
                // without a schema-level default (e.g. created_at/updated_at,
                // always supplied by the application, never defaulted) rather
                // than risk an ALTER TABLE failure on a populated table. An
                // index referencing that still-missing column can't be
                // created either -- warn and continue rather than fail boot;
                // a real migration must backfill the column first.
                if e.to_string().contains("no such column") {
                    tracing::warn!(
                        statement = %stmt,
                        error = %e,
                        "sqlite: skipping index on a column reconcile could not add"
                    );
                    continue;
                }
                return Err(e.into());
            }
        }
        // Complete trigger bodies must bypass SCHEMA's semicolon splitter.
        // Install/backfill atomically before exposing this storage to callers.
        let mut retirement = helpers::begin_immediate(&self.pool).await?;
        sqlx::raw_sql(include_str!("physical_retirement.sql"))
            .execute(&mut *retirement)
            .await?;
        let complete: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM schema_versions WHERE version=60)")
                .fetch_one(&mut *retirement)
                .await?;
        if !complete {
            sqlx::query("INSERT OR IGNORE INTO physical_instance_retirements SELECT source_instance_id,tenant_id,continuity_id,capsule_id,created_at FROM capsule_source_cuts WHERE state IN ('sealed','retired','acknowledged')")
                .execute(&mut *retirement).await?;
            // Publish completion in the same transaction as evidence/guards.
            // Subsequent boots install guards without scanning transfer history.
            sqlx::query("INSERT OR IGNORE INTO schema_versions(version) VALUES(60)")
                .execute(&mut *retirement)
                .await?;
        }
        let quarantined: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM schema_versions WHERE version=61)")
                .fetch_one(&mut *retirement)
                .await?;
        if !quarantined {
            sqlx::query("UPDATE task_instances SET state='paused',claimed_at=NULL,next_fire_at=NULL,updated_at=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE state IN ('scheduled','running','waiting','paused') AND (state!='paused' OR claimed_at IS NOT NULL OR next_fire_at IS NOT NULL) AND EXISTS(SELECT 1 FROM physical_instance_retirements retired WHERE retired.instance_id=task_instances.id)")
                .execute(&mut *retirement).await?;
            sqlx::query("INSERT OR IGNORE INTO schema_versions(version) VALUES(61)")
                .execute(&mut *retirement)
                .await?;
        }
        sqlx::raw_sql(include_str!("captured_source.sql"))
            .execute(&mut *retirement)
            .await?;
        let captured_quarantined: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM schema_versions WHERE version=62)")
                .fetch_one(&mut *retirement)
                .await?;
        if !captured_quarantined {
            sqlx::query("UPDATE task_instances SET state='paused',claimed_at=NULL,next_fire_at=NULL,updated_at=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE state IN ('scheduled','running','waiting','paused') AND (state!='paused' OR claimed_at IS NOT NULL OR next_fire_at IS NOT NULL) AND EXISTS(SELECT 1 FROM capsule_source_cuts cut WHERE cut.source_instance_id=task_instances.id AND cut.state IN ('captured','sealed') AND cut.state='captured')")
                .execute(&mut *retirement).await?;
            sqlx::query("INSERT OR IGNORE INTO schema_versions(version) VALUES(62)")
                .execute(&mut *retirement)
                .await?;
        }
        sqlx::raw_sql(include_str!("worker_outcomes.sql"))
            .execute(&mut *retirement)
            .await?;
        sqlx::query("INSERT OR IGNORE INTO schema_versions(version) VALUES(65)")
            .execute(&mut *retirement)
            .await?;
        sqlx::raw_sql(include_str!("worker_outcome_encoding.sql"))
            .execute(&mut *retirement)
            .await?;
        sqlx::query("INSERT OR IGNORE INTO schema_versions(version) VALUES(66)")
            .execute(&mut *retirement)
            .await?;
        let integrated_schema: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM schema_versions WHERE version=67)")
                .fetch_one(&mut *retirement)
                .await?;
        if !integrated_schema {
            sqlx::raw_sql(include_str!("worker_outcome_integrations.sql"))
                .execute(&mut *retirement)
                .await?;
            sqlx::query("INSERT OR IGNORE INTO schema_versions(version) VALUES(67)")
                .execute(&mut *retirement)
                .await?;
        }
        sqlx::raw_sql(include_str!("worker_resolution.sql"))
            .execute(&mut *retirement)
            .await?;
        sqlx::query("INSERT OR IGNORE INTO schema_versions(version) VALUES(68)")
            .execute(&mut *retirement)
            .await?;
        let resolution_application_schema: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM schema_versions WHERE version=69)")
                .fetch_one(&mut *retirement)
                .await?;
        if !resolution_application_schema {
            sqlx::raw_sql(include_str!("worker_resolution_application.sql"))
                .execute(&mut *retirement)
                .await?;
            sqlx::query("INSERT OR IGNORE INTO schema_versions(version) VALUES(69)")
                .execute(&mut *retirement)
                .await?;
        }
        let issued_claim_schema: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM schema_versions WHERE version=70)")
                .fetch_one(&mut *retirement)
                .await?;
        if !issued_claim_schema {
            sqlx::raw_sql(include_str!("worker_claims.sql"))
                .execute(&mut *retirement)
                .await?;
            sqlx::query("INSERT OR IGNORE INTO schema_versions(version) VALUES(70)")
                .execute(&mut *retirement)
                .await?;
        }
        sqlx::raw_sql(include_str!("delegation_publications.sql"))
            .execute(&mut *retirement)
            .await?;
        sqlx::query("INSERT OR IGNORE INTO schema_versions(version) VALUES(72)")
            .execute(&mut *retirement)
            .await?;
        sqlx::raw_sql(include_str!("delegation_proxy_execution.sql"))
            .execute(&mut *retirement)
            .await?;
        sqlx::query("UPDATE task_instances SET state=CASE WHEN state='running' OR EXISTS(SELECT 1 FROM delegation_proxy_native_history history WHERE history.instance_id=task_instances.id) THEN 'paused' ELSE 'waiting' END,claimed_at=NULL,next_fire_at=NULL,updated_at=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE state IN ('running','scheduled') AND EXISTS(SELECT 1 FROM delegation_proxy_instances relay WHERE relay.instance_id=task_instances.id)")
            .execute(&mut *retirement).await?;
        sqlx::query("INSERT OR IGNORE INTO schema_versions(version) VALUES(73)")
            .execute(&mut *retirement)
            .await?;
        sqlx::raw_sql(include_str!("delegation_definitions.sql"))
            .execute(&mut *retirement)
            .await?;
        sqlx::query("INSERT OR IGNORE INTO schema_versions(version) VALUES(74)")
            .execute(&mut *retirement)
            .await?;
        let reconciliation_schema: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM schema_versions WHERE version=71)")
                .fetch_one(&mut *retirement)
                .await?;
        if !reconciliation_schema {
            sqlx::raw_sql(include_str!("worker_reconciliation.sql"))
                .execute(&mut *retirement)
                .await?;
            sqlx::query("INSERT OR IGNORE INTO schema_versions(version) VALUES(71)")
                .execute(&mut *retirement)
                .await?;
        }
        sqlx::raw_sql(include_str!("worker_admissions.sql"))
            .execute(&mut *retirement)
            .await?;
        sqlx::query("INSERT OR IGNORE INTO schema_versions(version) VALUES(64)")
            .execute(&mut *retirement)
            .await?;
        sqlx::raw_sql(include_str!("worker_invocations.sql"))
            .execute(&mut *retirement)
            .await?;
        let activations: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM schema_versions WHERE version=63)")
                .fetch_one(&mut *retirement)
                .await?;
        if !activations {
            sqlx::query("UPDATE execution_tree SET activation_id=lower(hex(randomblob(16))) WHERE activation_id IS NULL").execute(&mut *retirement).await?;
            sqlx::query("INSERT OR IGNORE INTO schema_versions(version) VALUES(63)")
                .execute(&mut *retirement)
                .await?;
        }
        let rollout_controls: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM schema_versions WHERE version=75)")
                .fetch_one(&mut *retirement)
                .await?;
        if !rollout_controls {
            sqlx::raw_sql(include_str!("worker_rollout_controls.sql"))
                .execute(&mut *retirement)
                .await?;
            sqlx::query("INSERT OR IGNORE INTO schema_versions(version) VALUES(75)")
                .execute(&mut *retirement)
                .await?;
        }
        let route_observations: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM schema_versions WHERE version=76)")
                .fetch_one(&mut *retirement)
                .await?;
        if !route_observations {
            sqlx::raw_sql(include_str!("worker_route_observations.sql"))
                .execute(&mut *retirement)
                .await?;
            sqlx::query("INSERT OR IGNORE INTO schema_versions(version) VALUES(76)")
                .execute(&mut *retirement)
                .await?;
        }
        sqlx::raw_sql(schema::READONLY_HISTORY_TRIGGER)
            .execute(&mut *retirement)
            .await?;
        sqlx::raw_sql(schema::MIGRATION_SIGNAL_CUT_TRIGGER)
            .execute(&mut *retirement)
            .await?;
        sqlx::raw_sql(schema::CRON_MIGRATION_TRIGGERS)
            .execute(&mut *retirement)
            .await?;
        sqlx::raw_sql(schema::WASM_RETIREMENT_TRIGGERS)
            .execute(&mut *retirement)
            .await?;
        let deferred_cancel: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM schema_versions WHERE version=88)")
                .fetch_one(&mut *retirement)
                .await?;
        if !deferred_cancel {
            sqlx::raw_sql(include_str!("deferred_cancel.sql"))
                .execute(&mut *retirement)
                .await?;
            sqlx::query("INSERT INTO schema_versions(version) VALUES(88)")
                .execute(&mut *retirement)
                .await?;
        }
        retirement.commit().await?;
        self.backfill_legacy_api_key_capabilities().await?;
        self.record_schema_version().await?;
        Ok(())
    }

    /// Keys minted before capability scoping were reconciled with an empty
    /// `capabilities_json` (the old column default). They predate scoping and
    /// keep full access, matching the Postgres migration 075 default. New
    /// writes reject an empty grant, so only such legacy rows can match, and
    /// the read path treats any empty list as *no* capabilities (fail closed).
    async fn backfill_legacy_api_key_capabilities(&self) -> Result<(), StorageError> {
        let all = serde_json::to_string(&orch8_types::api_key::ApiCapability::all())?;
        sqlx::query("UPDATE api_keys SET capabilities_json = ?1 WHERE capabilities_json = '[]'")
            .bind(all)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Additively reconcile the live DB's columns against the canonical
    /// [`schema::SCHEMA`]. Safe by construction: it only ever issues
    /// `ALTER TABLE … ADD COLUMN` for columns that are absent, and skips any
    /// `NOT NULL` column without a default (SQLite forbids adding those to a
    /// populated table) rather than risk a failure or data loss. The desired
    /// column set is derived from the schema itself at runtime — there is no
    /// hand-maintained migration list to drift out of sync.
    async fn reconcile_columns(&self) -> Result<(), StorageError> {
        // Build a throwaway reference DB from the canonical schema so we can
        // introspect the *intended* shape without hardcoding it.
        let ref_opts = SqliteConnectOptions::from_str("sqlite::memory:")
            .map_err(|e| StorageError::Connection(e.to_string()))?
            .create_if_missing(true);
        let ref_pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(ref_opts)
            .await
            .map_err(|e| StorageError::Connection(e.to_string()))?;
        sqlx::query(schema::SCHEMA)
            .execute(&ref_pool)
            .await
            .map_err(|error| StorageError::Query(format!("reference schema: {error}")))?;

        let tables: Vec<String> =
            sqlx::query_scalar("SELECT name FROM sqlite_master WHERE type = 'table'")
                .fetch_all(&ref_pool)
                .await?;

        for table in tables {
            // `PRAGMA table_info` takes no bind parameters; the table name comes
            // from our own schema's sqlite_master (never user input), but guard
            // the identifier defensively all the same.
            if !table.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
                continue;
            }
            let want = column_defs(&ref_pool, &table).await?;
            let have = column_defs(&self.pool, &table).await?;

            for col in &want {
                if have.iter().any(|c| c.name == col.name) {
                    continue;
                }
                // Cannot add a NOT NULL column without a default to a table that
                // may already hold rows — skip loudly rather than fail boot.
                if col.notnull && col.dflt_value.is_none() {
                    tracing::warn!(
                        table = %table,
                        column = %col.name,
                        "sqlite reconcile: cannot add NOT NULL column without default; \
                         skipping (requires a manual migration)"
                    );
                    continue;
                }
                let mut ddl = format!(
                    "ALTER TABLE {} ADD COLUMN {} {}",
                    table, col.name, col.col_type
                );
                if col.notnull {
                    ddl.push_str(" NOT NULL");
                }
                if let Some(ref dflt) = col.dflt_value {
                    ddl.push_str(" DEFAULT ");
                    ddl.push_str(dflt);
                }
                sqlx::query(AssertSqlSafe(ddl.as_str()))
                    .execute(&self.pool)
                    .await?;
                tracing::info!(table = %table, column = %col.name, "sqlite reconcile: added missing column");
            }
        }

        ref_pool.close().await;
        Ok(())
    }

    /// Record the bundled schema version in `schema_versions` and warn if the
    /// DB has a newer version applied (suggesting a downgrade). Ref#15.
    async fn record_schema_version(&self) -> Result<(), StorageError> {
        let current = schema::SCHEMA_VERSION;

        let max_version: Option<i64> =
            sqlx::query_scalar("SELECT MAX(version) FROM schema_versions")
                .fetch_optional(&self.pool)
                .await?
                .flatten();

        if let Some(existing) = max_version
            && existing > current
        {
            tracing::warn!(
                db_version = existing,
                binary_version = current,
                "sqlite schema: database was previously migrated past this binary's \
                 bundled schema version — this binary may be an older build"
            );
        }

        // `INSERT OR IGNORE` so repeated boots at the same version don't
        // produce duplicate rows.
        sqlx::query("INSERT OR IGNORE INTO schema_versions (version) VALUES (?)")
            .bind(current)
            .execute(&self.pool)
            .await?;
        Ok(())
    }
}

// ============================================================================
// Sub-trait 1: SequenceStore
// ============================================================================

#[async_trait]
impl crate::SequenceStore for SqliteStorage {
    // === Sequences ===

    async fn create_sequence(&self, seq: &SequenceDefinition) -> Result<(), StorageError> {
        sequences::create(self, seq).await
    }

    async fn get_sequence(
        &self,
        id: SequenceId,
    ) -> Result<Option<SequenceDefinition>, StorageError> {
        sequences::get(self, id).await
    }

    async fn get_sequences(
        &self,
        ids: &[SequenceId],
    ) -> Result<Vec<SequenceDefinition>, StorageError> {
        sequences::get_many(self, ids).await
    }

    async fn get_sequence_by_name(
        &self,
        tenant_id: &TenantId,
        namespace: &Namespace,
        name: &str,
        version: Option<i32>,
    ) -> Result<Option<SequenceDefinition>, StorageError> {
        sequences::get_by_name(self, tenant_id, namespace, name, version).await
    }

    async fn list_sequence_versions(
        &self,
        tenant_id: &TenantId,
        namespace: &Namespace,
        name: &str,
    ) -> Result<Vec<SequenceDefinition>, StorageError> {
        sequences::list_versions(self, tenant_id, namespace, name).await
    }

    async fn list_sequences(
        &self,
        tenant_id: Option<&TenantId>,
        namespace: Option<&Namespace>,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<SequenceDefinition>, StorageError> {
        sequences::list_all(self, tenant_id, namespace, limit, offset).await
    }

    async fn list_embed_visible_sequences(
        &self,
        tenant_id: &TenantId,
        sub_tenant: &str,
        tenant_level: &crate::EmbedTenantLevel,
        limit: u32,
    ) -> Result<Vec<SequenceDefinition>, StorageError> {
        sequences::list_embed_visible(self, tenant_id, sub_tenant, tenant_level, limit).await
    }

    async fn count_sub_tenant_sequence_names(
        &self,
        tenant_id: &TenantId,
        sub_tenant: &str,
    ) -> Result<u64, StorageError> {
        sequences::count_sub_tenant_names(self, tenant_id, sub_tenant).await
    }

    async fn deprecate_sequence(&self, id: SequenceId) -> Result<(), StorageError> {
        sequences::deprecate(self, id).await
    }

    async fn update_sequence_status(
        &self,
        id: SequenceId,
        status: &str,
    ) -> Result<(), StorageError> {
        sequences::update_status(self, id, status).await
    }

    async fn delete_sequence(&self, id: SequenceId) -> Result<(), StorageError> {
        sequences::delete(self, id).await
    }

    async fn create_release(
        &self,
        release: &orch8_types::release::WorkflowRelease,
    ) -> Result<(), StorageError> {
        releases::create(self, release).await
    }

    async fn get_release(
        &self,
        id: Uuid,
    ) -> Result<Option<orch8_types::release::WorkflowRelease>, StorageError> {
        releases::get(self, id).await
    }

    async fn list_releases(
        &self,
        tenant_id: Option<&TenantId>,
        limit: u32,
    ) -> Result<Vec<orch8_types::release::WorkflowRelease>, StorageError> {
        releases::list(self, tenant_id, limit).await
    }

    async fn list_release_page(
        &self,
        tenant: &TenantId,
        query: &crate::release_inventory::ReleasePageFilter,
        limit: u32,
    ) -> Result<Vec<orch8_types::release::WorkflowRelease>, StorageError> {
        releases::page(self, tenant, query, limit).await
    }

    async fn list_release_terminal_runs(
        &self,
        release: &orch8_types::release::WorkflowRelease,
        variant: orch8_types::release::ReleaseVariant,
        limit: u32,
    ) -> Result<Option<Vec<(Uuid, orch8_types::instance::InstanceState)>>, StorageError> {
        releases::terminal_runs(self, release, variant, limit)
            .await
            .map(Some)
    }

    async fn cas_release_state(
        &self,
        id: Uuid,
        expected: orch8_types::release::ReleaseState,
        next: orch8_types::release::ReleaseState,
        canary_percent: Option<u8>,
        canary_started_at: Option<chrono::DateTime<chrono::Utc>>,
    ) -> Result<bool, StorageError> {
        releases::cas_state(self, id, expected, next, canary_percent, canary_started_at).await
    }

    async fn cas_release_state_with_executors(
        &self,
        release: &orch8_types::release::WorkflowRelease,
        next: orch8_types::release::ReleaseState,
        canary_percent: Option<u8>,
        executors: &[Uuid],
    ) -> Result<bool, StorageError> {
        releases::cas_state_with_executors(self, release, next, canary_percent, executors).await
    }

    async fn cas_release_target(
        &self,
        release: &orch8_types::release::WorkflowRelease,
        target: Option<&orch8_types::release::ReleaseTarget>,
    ) -> Result<bool, StorageError> {
        releases::cas_target(self, release, target).await
    }

    async fn set_release_validation_summary(
        &self,
        id: Uuid,
        summary: &serde_json::Value,
    ) -> Result<(), StorageError> {
        releases::set_validation_summary(self, id, summary).await
    }

    async fn record_release_decision(
        &self,
        decision: &orch8_types::release::ReleaseDecision,
    ) -> Result<(), StorageError> {
        releases::record_decision(self, decision).await
    }

    async fn list_release_decisions(
        &self,
        release_id: Uuid,
    ) -> Result<Vec<orch8_types::release::ReleaseDecision>, StorageError> {
        releases::list_decisions(self, release_id).await
    }

    async fn find_routing_release_for_sequence(
        &self,
        baseline_sequence_id: SequenceId,
    ) -> Result<Option<orch8_types::release::WorkflowRelease>, StorageError> {
        releases::find_routing(self, baseline_sequence_id).await
    }

    async fn replace_sequence(
        &self,
        old_id: SequenceId,
        new: &SequenceDefinition,
    ) -> Result<(), StorageError> {
        sequences::replace(self, old_id, new).await
    }

    // SQLite has no advisory-lock primitive, so `manifest_locks` (a real
    // table, tenant_id as PK) stands in for one. Poll-with-backoff until the
    // row can be inserted rather than blocking on a DB-level lock -- SQLite's
    // single-writer model means a long `BEGIN IMMEDIATE` hold here would
    // stall every other write on the connection, whereas polling only blocks
    // the caller of this specific method.
    async fn acquire_manifest_lock(
        &self,
        tenant_id: &str,
    ) -> Result<crate::ManifestLockGuard, StorageError> {
        const MAX_ATTEMPTS: u32 = 100;
        const POLL_INTERVAL_MS: u64 = 50;
        // A lock row whose release never ran (process crash, or runtime
        // shutdown before the spawned DELETE executed) would otherwise wedge
        // the tenant permanently — every future acquire would poll out and
        // hard-fail. Rows older than this are presumed abandoned and
        // reclaimed below. Well above any realistic manifest-publish hold.
        const STALE_AFTER: chrono::Duration = chrono::Duration::minutes(5);
        if let Err(e) =
            sqlx::query("DELETE FROM manifest_locks WHERE tenant_id = ?1 AND locked_at < ?2")
                .bind(tenant_id)
                .bind(helpers::ts(Utc::now() - STALE_AFTER))
                .execute(&self.pool)
                .await
        {
            tracing::warn!(
                error = %e,
                tenant_id = %tenant_id,
                "failed to reclaim stale sqlite manifest lock rows"
            );
        }
        for attempt in 0..MAX_ATTEMPTS {
            let locked_at = helpers::ts(Utc::now());
            let result =
                sqlx::query("INSERT INTO manifest_locks (tenant_id, locked_at) VALUES (?1, ?2)")
                    .bind(tenant_id)
                    .bind(&locked_at)
                    .execute(&self.pool)
                    .await;
            match result {
                Ok(_) => {
                    let pool = self.pool.clone();
                    let tenant_owned = tenant_id.to_string();
                    return Ok(crate::ManifestLockGuard::new(move || {
                        // `Drop` is synchronous, so the release has to be
                        // spawned. Guard against being dropped outside a
                        // runtime (spawn would panic); if the release never
                        // runs, the stale-row reclaim above heals the leak.
                        // The DELETE matches `locked_at` so a reclaimed-then-
                        // reacquired row is never deleted by the old holder.
                        if let Ok(handle) = tokio::runtime::Handle::try_current() {
                            handle.spawn(async move {
                                if let Err(e) = sqlx::query(
                                    "DELETE FROM manifest_locks WHERE tenant_id = ?1 AND locked_at = ?2",
                                )
                                .bind(&tenant_owned)
                                .bind(&locked_at)
                                .execute(&pool)
                                .await
                                {
                                    tracing::warn!(
                                        error = %e,
                                        tenant_id = %tenant_owned,
                                        "failed to release sqlite manifest lock row"
                                    );
                                }
                            });
                        } else {
                            tracing::warn!(
                                tenant_id = %tenant_owned,
                                "sqlite manifest lock guard dropped outside a tokio runtime; \
                                 lock row left for stale reclaim"
                            );
                        }
                    }));
                }
                Err(sqlx::Error::Database(e)) if e.is_unique_violation() => {
                    if attempt + 1 == MAX_ATTEMPTS {
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(POLL_INTERVAL_MS)).await;
                }
                Err(e) => return Err(e.into()),
            }
        }
        Err(StorageError::Query(format!(
            "acquire_manifest_lock: timed out waiting for tenant {tenant_id}"
        )))
    }
}

// ============================================================================
// Sub-trait 2: InstanceStore
// ============================================================================

#[async_trait]
impl crate::InstanceStore for SqliteStorage {
    // === Task Instances ===

    async fn restore_instance_snapshot(
        &self,
        snapshot: &crate::restore::InstanceSnapshot,
    ) -> Result<bool, StorageError> {
        restore::restore(self, snapshot, &crate::restore::InstanceHistory::default()).await
    }
    async fn restore_instance_snapshot_with_history(
        &self,
        snapshot: &crate::restore::InstanceSnapshot,
        history: &crate::restore::InstanceHistory,
    ) -> Result<bool, StorageError> {
        restore::restore(self, snapshot, history).await
    }

    async fn read_only_history_migration(
        &self,
        instance: InstanceId,
    ) -> Result<Option<Uuid>, StorageError> {
        let id: Option<String> = sqlx::query_scalar(
            "SELECT migration_id FROM readonly_instance_history WHERE instance_id=?",
        )
        .bind(instance.to_string())
        .fetch_optional(&self.pool)
        .await?;
        id.map(|id| {
            Uuid::parse_str(&id)
                .map_err(|_| StorageError::Constraint("invalid migration identity".into()))
        })
        .transpose()
    }

    async fn create_instance(&self, instance: &TaskInstance) -> Result<(), StorageError> {
        instances::create(self, instance).await
    }

    async fn create_child_instance_claimed(
        &self,
        parent_id: InstanceId,
        child: &TaskInstance,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        claimed_writes::create_child(self, parent_id, child, claim_token).await
    }

    async fn adopt_child_instance_claimed(
        &self,
        parent_id: InstanceId,
        child_id: InstanceId,
        expected_activation: &str,
        activation: &str,
        claim_token: DateTime<Utc>,
    ) -> Result<Option<crate::ChildAdoption>, StorageError> {
        claimed_writes::adopt_child(
            self,
            parent_id,
            child_id,
            expected_activation,
            activation,
            claim_token,
        )
        .await
    }

    async fn create_instance_admitted(
        &self,
        instance: &TaskInstance,
        max_active_instances: u64,
    ) -> Result<(), StorageError> {
        instances::create_admitted(self, instance, max_active_instances).await
    }

    async fn create_instances_batch(
        &self,
        instances: &[TaskInstance],
    ) -> Result<u64, StorageError> {
        instances::create_batch(self, instances).await
    }

    async fn create_instances_batch_admitted(
        &self,
        instances: &[TaskInstance],
        limits: &std::collections::HashMap<TenantId, u64>,
    ) -> Result<u64, StorageError> {
        instances::create_batch_admitted(self, instances, limits).await
    }

    async fn create_prepared_instances(
        &self,
        instances: &[crate::externalizing::PreparedInstance],
    ) -> Result<u64, StorageError> {
        instances::create_prepared(self, instances).await
    }

    async fn update_prepared_context(
        &self,
        id: InstanceId,
        context: &orch8_types::context::ExecutionContext,
        payloads: &[(String, serde_json::Value)],
    ) -> Result<(), StorageError> {
        instances::update_prepared(self, id, context, payloads).await
    }

    async fn update_prepared_context_cas(
        &self,
        id: InstanceId,
        context: &orch8_types::context::ExecutionContext,
        payloads: &[crate::externalizing::ExternalizedRef],
        expected_updated_at: DateTime<Utc>,
        claim_token: Option<DateTime<Utc>>,
    ) -> Result<bool, StorageError> {
        instances::update_prepared_cas(
            self,
            id,
            context,
            payloads,
            expected_updated_at,
            claim_token,
        )
        .await
    }

    async fn create_instance_externalized(
        &self,
        instance: &TaskInstance,
        threshold_bytes: u32,
    ) -> Result<(), StorageError> {
        instances::create_externalized(self, instance, threshold_bytes).await
    }

    async fn create_instances_batch_externalized(
        &self,
        instances: &[TaskInstance],
        threshold_bytes: u32,
    ) -> Result<u64, StorageError> {
        instances::create_batch_externalized(self, instances, threshold_bytes).await
    }

    async fn get_instance_for_caller(
        &self,
        caller: InstanceId,
        tenant: &TenantId,
        target: InstanceId,
    ) -> Result<Option<TaskInstance>, StorageError> {
        instances::get_for_caller(self, caller, tenant, target).await
    }

    async fn get_mobile_instance(
        &self,
        access: &crate::MobileInstanceAccess,
        id: InstanceId,
    ) -> Result<Option<TaskInstance>, StorageError> {
        mobile_access::get(self, access, id).await
    }
    async fn cancel_mobile_instance(
        &self,
        access: &crate::MobileInstanceAccess,
        id: InstanceId,
    ) -> Result<Option<InstanceState>, StorageError> {
        mobile_access::cancel(self, access, id).await
    }

    async fn complete_mobile_step(
        &self,
        access: &crate::MobileInstanceAccess,
        expected_updated_at: DateTime<Utc>,
        context: &orch8_types::context::ExecutionContext,
        signal: &orch8_types::signal::Signal,
    ) -> Result<bool, StorageError> {
        mobile_access::complete(self, access, expected_updated_at, context, signal).await
    }

    async fn get_instance(&self, id: InstanceId) -> Result<Option<TaskInstance>, StorageError> {
        instances::get(self, id).await
    }

    async fn claim_due_instances(
        &self,
        now: DateTime<Utc>,
        limit: u32,
        max_per_tenant: u32,
    ) -> Result<Vec<TaskInstance>, StorageError> {
        instances::claim_due(self, now, limit, max_per_tenant).await
    }

    async fn has_due_higher_priority(
        &self,
        now: chrono::DateTime<chrono::Utc>,
        priority: orch8_types::instance::Priority,
    ) -> Result<bool, StorageError> {
        instances::has_due_higher_priority(self, now, priority).await
    }

    async fn update_instance_state(
        &self,
        id: InstanceId,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<(), StorageError> {
        instances::update_state(self, id, new_state, next_fire_at).await
    }

    async fn batch_reschedule_instances(
        &self,
        ids: &[InstanceId],
        fire_at: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        instances::batch_reschedule(self, ids, fire_at).await
    }

    async fn conditional_update_instance_state(
        &self,
        id: InstanceId,
        expected_state: InstanceState,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<bool, StorageError> {
        instances::conditional_update_state(self, id, expected_state, new_state, next_fire_at).await
    }

    async fn conditional_update_claimed_instance_state(
        &self,
        id: InstanceId,
        claimed_at: DateTime<Utc>,
        expected_state: InstanceState,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<bool, StorageError> {
        instances::conditional_update_claimed_state(
            self,
            id,
            claimed_at,
            expected_state,
            new_state,
            next_fire_at,
        )
        .await
    }

    async fn commit_lifecycle_transition(
        &self,
        transition: crate::LifecycleTransition<'_>,
    ) -> Result<bool, StorageError> {
        instances::commit_lifecycle_transition(self, transition).await
    }

    async fn conditional_update_instance_state_with_outbox(
        &self,
        id: InstanceId,
        expected_state: InstanceState,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
        entries: &[orch8_types::webhook_outbox::WebhookOutboxEntry],
    ) -> Result<bool, StorageError> {
        instances::conditional_update_state_with_outbox(
            self,
            id,
            expected_state,
            new_state,
            next_fire_at,
            entries,
        )
        .await
    }

    async fn conditional_update_claimed_instance_state_with_outbox(
        &self,
        id: InstanceId,
        claimed_at: DateTime<Utc>,
        expected_state: InstanceState,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
        entries: &[orch8_types::webhook_outbox::WebhookOutboxEntry],
    ) -> Result<bool, StorageError> {
        instances::conditional_update_claimed_state_with_outbox(
            self,
            id,
            claimed_at,
            expected_state,
            new_state,
            next_fire_at,
            entries,
        )
        .await
    }

    async fn update_instance_context_externalized(
        &self,
        id: InstanceId,
        context: &orch8_types::context::ExecutionContext,
        threshold_bytes: u32,
    ) -> Result<(), StorageError> {
        instances::update_context_externalized(self, id, context, threshold_bytes).await
    }

    async fn update_instance_context(
        &self,
        id: InstanceId,
        context: &orch8_types::context::ExecutionContext,
    ) -> Result<(), StorageError> {
        instances::update_context(self, id, context).await
    }

    async fn update_instance_context_cas_claimed(
        &self,
        id: InstanceId,
        context: &orch8_types::context::ExecutionContext,
        expected_updated_at: DateTime<Utc>,
        claim_token: DateTime<Utc>,
    ) -> Result<Option<bool>, StorageError> {
        claimed_writes::context_cas(self, id, context, expected_updated_at, claim_token).await
    }
    async fn merge_context_data_claimed(
        &self,
        id: InstanceId,
        key: &str,
        value: &serde_json::Value,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        claimed_writes::merge_context(self, id, key, value, claim_token).await
    }

    async fn update_instance_context_cas(
        &self,
        id: InstanceId,
        context: &orch8_types::context::ExecutionContext,
        expected_updated_at: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        instances::update_context_cas(self, id, context, expected_updated_at).await
    }

    async fn ensure_instance_run_started(
        &self,
        id: InstanceId,
        run_id: &str,
        started_at: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        instances::ensure_instance_run_started(self, id, run_id, started_at).await
    }

    async fn ensure_instance_run_started_claimed(
        &self,
        id: InstanceId,
        run_id: &str,
        started_at: DateTime<Utc>,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        claimed_writes::ensure_run_started(self, id, run_id, started_at, claim_token).await
    }

    async fn reset_instance_run(&self, id: InstanceId, run_id: &str) -> Result<(), StorageError> {
        instances::reset_instance_run(self, id, run_id).await
    }

    async fn increment_total_steps(&self, id: InstanceId) -> Result<u32, StorageError> {
        instances::increment_total_steps(self, id).await
    }

    async fn update_instance_current_step_started_at(
        &self,
        id: InstanceId,
        ts: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        instances::update_current_step_started_at(self, id, ts).await
    }

    async fn update_instance_sequence(
        &self,
        id: InstanceId,
        new_sequence_id: SequenceId,
    ) -> Result<(), StorageError> {
        instances::update_sequence(self, id, new_sequence_id).await
    }

    async fn merge_context_data(
        &self,
        id: InstanceId,
        key: &str,
        value: &serde_json::Value,
    ) -> Result<(), StorageError> {
        instances::merge_context_data(self, id, key, value).await
    }

    async fn merge_instance_metadata_claimed(
        &self,
        id: InstanceId,
        patch: &serde_json::Value,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        claimed_writes::merge_metadata(self, id, patch, claim_token).await
    }

    async fn merge_instance_metadata(
        &self,
        id: InstanceId,
        patch: &serde_json::Value,
    ) -> Result<(), StorageError> {
        instances::merge_metadata(self, id, patch).await
    }

    async fn list_instances(
        &self,
        filter: &InstanceFilter,
        pagination: &Pagination,
    ) -> Result<Vec<TaskInstance>, StorageError> {
        instances::list(self, filter, pagination).await
    }

    async fn list_instances_keyset(
        &self,
        filter: &InstanceFilter,
        before: Option<InstanceId>,
        limit: u32,
    ) -> Result<Vec<TaskInstance>, StorageError> {
        instances::list_keyset(self, filter, before, limit).await
    }

    async fn list_waiting_with_trees(
        &self,
        filter: &InstanceFilter,
        pagination: &Pagination,
    ) -> Result<Vec<(TaskInstance, Vec<ExecutionNode>)>, StorageError> {
        instances::list_waiting_with_trees(self, filter, pagination).await
    }

    async fn count_instances(&self, filter: &InstanceFilter) -> Result<u64, StorageError> {
        instances::count(self, filter).await
    }

    async fn any_instance_in_state(&self, state: InstanceState) -> Result<bool, StorageError> {
        let exists: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM task_instances WHERE state = ?1)")
                .bind(state.to_string())
                .fetch_one(&self.pool)
                .await?;
        Ok(exists)
    }

    async fn bulk_update_state(
        &self,
        filter: &InstanceFilter,
        new_state: InstanceState,
    ) -> Result<u64, StorageError> {
        instances::bulk_update_state(self, filter, new_state).await
    }

    async fn bulk_reschedule(
        &self,
        filter: &InstanceFilter,
        offset_secs: i64,
    ) -> Result<u64, StorageError> {
        instances::bulk_reschedule(self, filter, offset_secs).await
    }

    // === Idempotency ===

    async fn find_by_idempotency_key(
        &self,
        tenant_id: &TenantId,
        idempotency_key: &str,
    ) -> Result<Option<TaskInstance>, StorageError> {
        misc::find_by_idempotency_key(self, tenant_id, idempotency_key).await
    }

    // === Concurrency ===

    async fn count_running_by_concurrency_key(
        &self,
        tenant_id: &str,
        concurrency_key: &str,
    ) -> Result<i64, StorageError> {
        misc::count_running_by_concurrency_key(self, tenant_id, concurrency_key).await
    }

    async fn count_running_by_concurrency_keys(
        &self,
        keys: &[(&str, &str)],
    ) -> Result<std::collections::HashMap<(String, String), i64>, StorageError> {
        misc::count_running_by_concurrency_keys(self, keys).await
    }

    async fn concurrency_position(
        &self,
        instance_id: InstanceId,
        concurrency_key: &str,
    ) -> Result<i64, StorageError> {
        misc::concurrency_position(self, instance_id, concurrency_key).await
    }

    // === Recovery ===

    async fn recover_stale_instances(
        &self,
        stale_threshold: Duration,
    ) -> Result<u64, StorageError> {
        misc::recover_stale_instances(self, stale_threshold).await
    }

    async fn verify_instance_claim(
        &self,
        instance_id: InstanceId,
        tenant_id: &TenantId,
        claimed_at: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT EXISTS(SELECT 1 FROM task_instances WHERE id=?1 AND tenant_id=?2 AND state='running' AND claimed_at=?3 AND NOT EXISTS (SELECT 1 FROM delegation_proxy_instances relay WHERE relay.instance_id=task_instances.id) AND {scope})",
            scope = mobile_execution::ALLOWED
        )))
        .bind(instance_id.to_string()).bind(tenant_id.as_str()).bind(claimed_at.to_rfc3339())
        .fetch_one(&self.pool).await.map_err(Into::into)
    }

    async fn heartbeat_instance(
        &self,
        instance_id: InstanceId,
        claimed_at: DateTime<Utc>,
    ) -> Result<crate::InstanceLease, StorageError> {
        misc::heartbeat_instance(self, instance_id, claimed_at).await
    }

    // === Sub-Sequences ===

    async fn get_child_instances(
        &self,
        parent_instance_id: InstanceId,
    ) -> Result<Vec<TaskInstance>, StorageError> {
        misc::get_child_instances(self, parent_instance_id).await
    }

    async fn get_child_for_activation(
        &self,
        parent_instance_id: InstanceId,
        block_id: &str,
        activation: &str,
    ) -> Result<Option<TaskInstance>, StorageError> {
        misc::get_child_for_activation(self, parent_instance_id, block_id, activation).await
    }

    async fn get_child_for_adoption(
        &self,
        parent_instance_id: InstanceId,
        block_id: &str,
        activation_suffix: &str,
    ) -> Result<Option<TaskInstance>, StorageError> {
        misc::get_child_for_adoption(self, parent_instance_id, block_id, activation_suffix).await
    }

    async fn list_orphaned_children(&self, limit: u32) -> Result<Vec<InstanceId>, StorageError> {
        misc::list_orphaned_children(self, limit).await
    }

    // === Dynamic Step Injection ===

    async fn inject_blocks(
        &self,
        instance_id: InstanceId,
        blocks_json: &serde_json::Value,
    ) -> Result<(), StorageError> {
        misc::inject_blocks(self, instance_id, blocks_json).await
    }

    async fn inject_blocks_at_position(
        &self,
        instance_id: InstanceId,
        new_blocks_json: &serde_json::Value,
        position: Option<usize>,
    ) -> Result<serde_json::Value, StorageError> {
        misc::inject_blocks_at_position(self, instance_id, new_blocks_json, position).await
    }

    async fn get_injected_blocks(
        &self,
        instance_id: InstanceId,
    ) -> Result<Option<serde_json::Value>, StorageError> {
        misc::get_injected_blocks(self, instance_id).await
    }

    // === Emit Event Dedupe ===

    async fn record_or_get_emit_dedupe(
        &self,
        scope: &crate::DedupeScope,
        key: &str,
        candidate_child: InstanceId,
    ) -> Result<crate::EmitDedupeOutcome, StorageError> {
        misc::record_or_get_emit_dedupe(self, scope, key, candidate_child).await
    }

    async fn create_instance_with_dedupe(
        &self,
        scope: &crate::DedupeScope,
        key: &str,
        instance: &TaskInstance,
    ) -> Result<crate::EmitDedupeOutcome, StorageError> {
        misc::create_instance_with_dedupe(self, scope, key, instance).await
    }

    async fn delete_expired_emit_event_dedupe(
        &self,
        older_than: chrono::DateTime<chrono::Utc>,
        limit: u32,
    ) -> Result<u64, StorageError> {
        misc::delete_expired_emit_event_dedupe(self, older_than, limit).await
    }

    // Bridge method for default externalization impls in InstanceStore trait.
    async fn batch_save_externalized_state(
        &self,
        instance_id: InstanceId,
        entries: &[(String, serde_json::Value)],
    ) -> Result<(), StorageError> {
        externalized::batch_save(self, instance_id, entries).await
    }
}

// ============================================================================
// Sub-trait 3: ExecutionTreeStore
// ============================================================================

#[async_trait]
impl crate::ExecutionTreeStore for SqliteStorage {
    async fn create_execution_node(&self, node: &ExecutionNode) -> Result<(), StorageError> {
        execution_tree::create_node(self, node).await
    }

    async fn create_execution_nodes_batch(
        &self,
        nodes: &[ExecutionNode],
    ) -> Result<(), StorageError> {
        execution_tree::create_batch(self, nodes).await
    }

    async fn create_execution_nodes_batch_claimed(
        &self,
        instance_id: InstanceId,
        nodes: &[ExecutionNode],
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        claimed_writes::create_nodes(self, instance_id, nodes, claim_token).await
    }
    async fn update_nodes_state_claimed(
        &self,
        instance_id: InstanceId,
        node_ids: &[ExecutionNodeId],
        state: NodeState,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        claimed_writes::nodes_state(self, instance_id, node_ids, state, claim_token).await
    }
    async fn batch_activate_nodes_claimed(
        &self,
        instance_id: InstanceId,
        node_ids: &[ExecutionNodeId],
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        claimed_writes::activate_nodes(self, instance_id, node_ids, claim_token).await
    }

    async fn get_execution_tree(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<ExecutionNode>, StorageError> {
        execution_tree::get_tree(self, instance_id).await
    }

    async fn get_execution_tree_page(
        &self,
        instance_id: InstanceId,
        after: Option<ExecutionNodeId>,
        limit: u32,
    ) -> Result<Vec<ExecutionNode>, StorageError> {
        execution_tree::get_page(self, instance_id, after, limit).await
    }

    async fn update_node_state(
        &self,
        node_id: ExecutionNodeId,
        state: NodeState,
    ) -> Result<(), StorageError> {
        execution_tree::update_node_state(self, node_id, state).await
    }
    async fn update_node_state_claimed(
        &self,
        instance_id: InstanceId,
        node_id: ExecutionNodeId,
        state: orch8_types::execution::NodeState,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        claimed_writes::node(self, instance_id, node_id, state, claim_token).await
    }

    async fn batch_activate_nodes(&self, node_ids: &[ExecutionNodeId]) -> Result<(), StorageError> {
        execution_tree::batch_activate_nodes(self, node_ids).await
    }

    async fn update_nodes_state(
        &self,
        node_ids: &[ExecutionNodeId],
        state: NodeState,
    ) -> Result<(), StorageError> {
        execution_tree::update_nodes_state(self, node_ids, state).await
    }

    async fn get_children(
        &self,
        parent_id: ExecutionNodeId,
    ) -> Result<Vec<ExecutionNode>, StorageError> {
        execution_tree::get_children(self, parent_id).await
    }

    async fn delete_execution_tree(&self, instance_id: InstanceId) -> Result<(), StorageError> {
        execution_tree::delete_tree(self, instance_id).await
    }
}

// ============================================================================
// Sub-trait 4: OutputStore
// ============================================================================

#[async_trait]
impl crate::OutputStore for SqliteStorage {
    async fn save_block_output(&self, output: &BlockOutput) -> Result<(), StorageError> {
        outputs::save(self, output).await
    }

    async fn save_block_output_claimed(
        &self,
        output: &BlockOutput,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        claimed_writes::output(self, output, claim_token).await
    }

    async fn get_block_output_claimed(
        &self,
        instance_id: InstanceId,
        tenant: &TenantId,
        block_id: &BlockId,
        claim_token: DateTime<Utc>,
    ) -> Result<crate::ClaimedRead<Option<BlockOutput>>, StorageError> {
        outputs::get_claimed(self, instance_id, tenant, block_id, claim_token).await
    }

    async fn get_scoped_block_output_attempt(
        &self,
        tenant: &TenantId,
        instance_id: InstanceId,
        block_id: &BlockId,
        attempt: u16,
    ) -> Result<Option<BlockOutput>, StorageError> {
        outputs::get_scoped_attempt(self, tenant, instance_id, block_id, attempt).await
    }

    async fn get_block_output(
        &self,
        instance_id: InstanceId,
        block_id: &BlockId,
    ) -> Result<Option<BlockOutput>, StorageError> {
        outputs::get(self, instance_id, block_id).await
    }

    async fn get_block_outputs_batch(
        &self,
        keys: &[(InstanceId, &BlockId)],
    ) -> Result<std::collections::HashMap<(InstanceId, BlockId), BlockOutput>, StorageError> {
        outputs::get_batch(self, keys).await
    }

    async fn get_latest_completed_outputs(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<BlockOutput>, StorageError> {
        outputs::get_latest_completed(self, instance_id).await
    }

    async fn get_comparison_outputs(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<BlockOutput>, StorageError> {
        outputs::get_comparison(self, instance_id).await
    }

    async fn get_latest_diagnostic_outputs(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<BlockOutput>, StorageError> {
        outputs::get_latest_diagnostic(self, instance_id).await
    }

    async fn get_all_outputs(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<BlockOutput>, StorageError> {
        outputs::get_all(self, instance_id).await
    }

    async fn get_outputs_after_created_at(
        &self,
        instance_id: InstanceId,
        after: Option<DateTime<Utc>>,
    ) -> Result<Vec<BlockOutput>, StorageError> {
        outputs::get_after_created_at(self, instance_id, after).await
    }

    async fn get_completed_block_ids(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<BlockId>, StorageError> {
        outputs::get_completed_ids(self, instance_id).await
    }

    async fn get_completed_block_ids_batch(
        &self,
        instance_ids: &[InstanceId],
    ) -> Result<std::collections::HashMap<InstanceId, Vec<BlockId>>, StorageError> {
        outputs::get_completed_ids_batch(self, instance_ids).await
    }

    async fn save_output_and_conditional_transition(
        &self,
        output: &BlockOutput,
        expected_state: InstanceState,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<bool, StorageError> {
        outputs::save_output_and_conditional_transition(
            self,
            output,
            expected_state,
            new_state,
            next_fire_at,
        )
        .await
    }

    async fn save_output_and_claimed_transition(
        &self,
        output: &BlockOutput,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        claimed_writes::output_and_transition(self, output, new_state, next_fire_at, claim_token)
            .await
    }

    async fn save_output_and_transition(
        &self,
        output: &BlockOutput,
        instance_id: InstanceId,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<(), StorageError> {
        outputs::save_output_and_transition(self, output, instance_id, new_state, next_fire_at)
            .await
    }

    async fn save_output_merge_context_and_transition(
        &self,
        output: &BlockOutput,
        instance_id: InstanceId,
        context: &orch8_types::context::ExecutionContext,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<(), StorageError> {
        outputs::save_output_merge_context_and_transition(
            self,
            output,
            instance_id,
            context,
            new_state,
            next_fire_at,
        )
        .await
    }

    async fn save_output_complete_node_and_transition(
        &self,
        output: &BlockOutput,
        node_id: orch8_types::ids::ExecutionNodeId,
        instance_id: InstanceId,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<(), StorageError> {
        outputs::save_output_complete_node_and_transition(
            self,
            output,
            node_id,
            instance_id,
            new_state,
            next_fire_at,
        )
        .await
    }

    async fn save_output_complete_node_merge_context_and_transition(
        &self,
        output: &BlockOutput,
        node_id: orch8_types::ids::ExecutionNodeId,
        instance_id: InstanceId,
        context: &orch8_types::context::ExecutionContext,
        new_state: InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<(), StorageError> {
        outputs::save_output_complete_node_merge_context_and_transition(
            self,
            output,
            node_id,
            instance_id,
            context,
            new_state,
            next_fire_at,
        )
        .await
    }

    async fn delete_block_outputs(
        &self,
        instance_id: InstanceId,
        block_id: &BlockId,
    ) -> Result<u64, StorageError> {
        outputs::delete_for_block(self, instance_id, block_id).await
    }

    async fn delete_block_outputs_batch_claimed(
        &self,
        instance_id: InstanceId,
        block_ids: &[BlockId],
        claim_token: DateTime<Utc>,
    ) -> Result<Option<u64>, StorageError> {
        claimed_writes::delete_outputs(self, instance_id, block_ids, claim_token).await
    }
    async fn compact_block_outputs(
        &self,
        instance_id: InstanceId,
        block_ids: &[&BlockId],
        retain: u32,
        claim_token: Option<DateTime<Utc>>,
    ) -> Result<Option<u64>, StorageError> {
        if retain == 0 || block_ids.is_empty() {
            return Ok(Some(0));
        }
        if let Some(token) = claim_token {
            let Some(mut tx) = claimed_writes::begin(self, instance_id, token).await? else {
                return Ok(None);
            };
            let deleted = outputs::compact_on(&mut tx, instance_id, block_ids, retain).await?;
            tx.commit().await?;
            Ok(Some(deleted))
        } else {
            let mut conn = self.pool.acquire().await?;
            outputs::compact_on(&mut conn, instance_id, block_ids, retain)
                .await
                .map(Some)
        }
    }
    async fn delete_block_output_by_id_claimed(
        &self,
        instance_id: InstanceId,
        id: Uuid,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        claimed_writes::delete_output(self, instance_id, id, claim_token).await
    }

    async fn delete_block_outputs_batch(
        &self,
        instance_id: InstanceId,
        block_ids: &[BlockId],
    ) -> Result<u64, StorageError> {
        outputs::delete_for_blocks(self, instance_id, block_ids).await
    }

    async fn delete_all_block_outputs(&self, instance_id: InstanceId) -> Result<u64, StorageError> {
        outputs::delete_all_for_instance(self, instance_id).await
    }

    async fn delete_sentinel_block_outputs(
        &self,
        instance_id: InstanceId,
    ) -> Result<u64, StorageError> {
        outputs::delete_sentinels_for_instance(self, instance_id).await
    }

    async fn delete_block_output_by_id(&self, id: Uuid) -> Result<(), StorageError> {
        outputs::delete_by_id(self, id).await
    }

    async fn get_replay_output_keys(
        &self,
        instance_id: InstanceId,
        max_history_rows: u32,
    ) -> Result<Option<Vec<crate::ReplayOutputKey>>, StorageError> {
        outputs::replay_keys(self, instance_id, max_history_rows).await
    }

    async fn get_inline_output_by_id(
        &self,
        instance_id: InstanceId,
        id: Uuid,
    ) -> Result<Option<BlockOutput>, StorageError> {
        outputs::inline_by_id(self, instance_id, id).await
    }

    async fn get_outputs_page(
        &self,
        instance_id: InstanceId,
        limit: u32,
        offset: u64,
    ) -> Result<Vec<BlockOutput>, StorageError> {
        outputs::get_page(self, instance_id, limit, offset).await
    }

    async fn copy_block_outputs(
        &self,
        src: InstanceId,
        dst: InstanceId,
        block_ids: &[BlockId],
    ) -> Result<u64, StorageError> {
        outputs::copy_for_blocks(self, src, dst, block_ids).await
    }
}

// ============================================================================
// Sub-trait 5: SignalStore
// ============================================================================

#[async_trait]
impl crate::SignalStore for SqliteStorage {
    async fn list_signal_history_page(
        &self,
        instance: InstanceId,
        after: Option<Uuid>,
        limit: u32,
    ) -> Result<Vec<Signal>, StorageError> {
        signals::list_history_page(self, instance, after, limit).await
    }

    async fn enqueue_signal(&self, signal: &Signal) -> Result<(), StorageError> {
        signals::enqueue(self, signal).await
    }

    async fn enqueue_signal_for_caller(
        &self,
        caller: InstanceId,
        tenant: &TenantId,
        signal: &Signal,
        claim_token: Option<DateTime<Utc>>,
    ) -> Result<bool, StorageError> {
        signals::enqueue_for_caller(self, caller, tenant, signal, claim_token).await
    }

    async fn enqueue_signal_if_active(&self, signal: &Signal) -> Result<(), StorageError> {
        signals::enqueue_if_active(self, signal).await
    }

    async fn ingest_event(
        &self,
        envelope: &orch8_types::event_correlation::EventEnvelope,
    ) -> Result<bool, StorageError> {
        events::ingest(self, envelope).await
    }

    async fn get_event(
        &self,
        id: Uuid,
    ) -> Result<Option<orch8_types::event_correlation::EventEnvelope>, StorageError> {
        events::get(self, id).await
    }

    async fn get_event_by_identity(
        &self,
        tenant_id: &str,
        event_name: &str,
        producer_event_id: &str,
    ) -> Result<Option<orch8_types::event_correlation::EventEnvelope>, StorageError> {
        events::get_by_identity(self, tenant_id, event_name, producer_event_id).await
    }
    async fn list_events(
        &self,
        tenant_id: &str,
        status: Option<orch8_types::event_correlation::EventStatus>,
        limit: u32,
    ) -> Result<Vec<orch8_types::event_correlation::EventEnvelope>, StorageError> {
        events::list(self, tenant_id, status, limit, 0).await
    }

    async fn list_events_page(
        &self,
        tenant_id: &str,
        status: Option<orch8_types::event_correlation::EventStatus>,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<orch8_types::event_correlation::EventEnvelope>, StorageError> {
        events::list(self, tenant_id, status, limit, offset).await
    }

    async fn find_pending_events(
        &self,
        tenant_id: &str,
        event_names: &[String],
        correlation_key: &str,
    ) -> Result<Vec<orch8_types::event_correlation::EventEnvelope>, StorageError> {
        events::find_pending(self, tenant_id, event_names, correlation_key).await
    }

    async fn consume_events(
        &self,
        event_ids: &[Uuid],
        instance_id: InstanceId,
    ) -> Result<u64, StorageError> {
        events::consume(self, event_ids, instance_id).await
    }

    async fn upsert_event_wait(
        &self,
        wait: &orch8_types::event_correlation::EventWait,
    ) -> Result<(), StorageError> {
        events::upsert_wait(self, wait).await
    }

    async fn register_event_wait(
        &self,
        wait: &orch8_types::event_correlation::EventWait,
    ) -> Result<orch8_types::event_correlation::EventWait, StorageError> {
        events::register_wait(self, wait).await
    }
    async fn match_event_wait(
        &self,
        wait: &orch8_types::event_correlation::EventWait,
        event_id: Option<Uuid>,
        notification: &Signal,
    ) -> Result<Option<crate::EventMatch>, StorageError> {
        events::match_wait(self, wait, event_id, notification).await
    }

    async fn upsert_event_wait_claimed(
        &self,
        wait: &orch8_types::event_correlation::EventWait,
        claim_token: DateTime<Utc>,
    ) -> Result<Option<orch8_types::event_correlation::EventWait>, StorageError> {
        claimed_writes::event_wait(self, wait, claim_token).await
    }

    async fn delete_event_waits_for_blocks(
        &self,
        instance_id: InstanceId,
        blocks: &[String],
    ) -> Result<u64, StorageError> {
        events::delete_waits(self, instance_id, blocks).await
    }
    async fn delete_event_waits_for_blocks_claimed(
        &self,
        instance_id: InstanceId,
        blocks: &[String],
        claim_token: DateTime<Utc>,
    ) -> Result<Option<u64>, StorageError> {
        claimed_writes::delete_event_waits(self, instance_id, blocks, claim_token).await
    }
    async fn get_event_wait(
        &self,
        instance_id: InstanceId,
        block_id: &str,
    ) -> Result<Option<orch8_types::event_correlation::EventWait>, StorageError> {
        events::get_wait(self, instance_id, block_id).await
    }

    async fn find_waiting_event_waits(
        &self,
        tenant_id: &str,
        event_name: &str,
        correlation_key: &str,
    ) -> Result<Vec<orch8_types::event_correlation::EventWait>, StorageError> {
        events::find_waiting(self, tenant_id, event_name, correlation_key).await
    }

    async fn update_event_wait(
        &self,
        wait: &orch8_types::event_correlation::EventWait,
        expected_status: orch8_types::event_correlation::WaitStatus,
        expected_matched_event_ids: &[Uuid],
    ) -> Result<bool, StorageError> {
        events::update_wait(self, wait, expected_status, expected_matched_event_ids).await
    }

    async fn expire_events_before(
        &self,
        cutoff: chrono::DateTime<chrono::Utc>,
    ) -> Result<u64, StorageError> {
        events::expire_before(self, cutoff).await
    }

    async fn get_pending_signals(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<Signal>, StorageError> {
        signals::get_pending(self, instance_id).await
    }

    async fn get_pending_signals_batch(
        &self,
        instance_ids: &[InstanceId],
    ) -> Result<std::collections::HashMap<InstanceId, Vec<Signal>>, StorageError> {
        signals::get_pending_batch(self, instance_ids).await
    }

    async fn defer_cancel_signal(
        &self,
        instance_id: InstanceId,
        signal_id: Uuid,
    ) -> Result<(), StorageError> {
        signals::defer_cancel(self, instance_id, signal_id).await
    }

    async fn has_deferred_cancel(&self, instance_id: InstanceId) -> Result<bool, StorageError> {
        signals::has_deferred_cancel(self, instance_id).await
    }

    async fn mark_signal_delivered(&self, signal_id: Uuid) -> Result<(), StorageError> {
        signals::mark_delivered(self, signal_id).await
    }

    async fn mark_signal_delivered_claimed(
        &self,
        instance_id: InstanceId,
        signal_id: Uuid,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        claimed_writes::deliver_signal(self, instance_id, signal_id, claim_token).await
    }

    async fn mark_signals_delivered(&self, signal_ids: &[Uuid]) -> Result<(), StorageError> {
        signals::mark_delivered_batch(self, signal_ids).await
    }

    async fn get_signalled_instance_ids(
        &self,
        limit: u32,
    ) -> Result<Vec<(InstanceId, InstanceState)>, StorageError> {
        signals::get_signalled_instance_ids(self, limit).await
    }
}

// ============================================================================
// Sub-trait 6: WorkerStore
// ============================================================================

#[async_trait]
impl crate::WorkerStore for SqliteStorage {
    async fn verify_worker_admission(&self) -> Result<(), StorageError> {
        sqlx::query(
            "SELECT task.id FROM worker_tasks task
             JOIN worker_task_invocations invocation ON 1=0
             JOIN worker_task_admissions admission ON 1=0
             WHERE 1=0",
        )
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn claim_worker_tasks_with_authority(
        &self,
        request: &crate::worker_claim::WorkerClaimRequest,
    ) -> Result<Vec<WorkerTask>, StorageError> {
        self.claim_worker_tasks_with_transport(request)
            .await
            .map(crate::worker_claim::WorkerClaimBatch::into_tasks)
    }
    async fn claim_worker_tasks_with_transport(
        &self,
        request: &crate::worker_claim::WorkerClaimRequest,
    ) -> Result<crate::worker_claim::WorkerClaimBatch, StorageError> {
        request.validate()?;
        let authority = Some(request);
        if let Some(capabilities) = &request.capabilities {
            return workers::claim_matching(
                self,
                &request.handler_name,
                &request.worker_id,
                request.tenant_id.as_ref(),
                request.queue_name.as_deref(),
                crate::worker_claim::ClaimRuntime {
                    capabilities,
                    request: authority,
                },
                request.limit,
            )
            .await;
        }
        match (request.queue_name.as_deref(), request.tenant_id.as_ref()) {
            (Some(queue), Some(tenant)) => {
                misc::claim_worker_tasks_from_queue_for_tenant(
                    self,
                    queue,
                    &request.handler_name,
                    &request.worker_id,
                    tenant,
                    request.limit,
                    authority,
                )
                .await
            }
            (Some(queue), None) => {
                misc::claim_worker_tasks_from_queue(
                    self,
                    queue,
                    &request.handler_name,
                    &request.worker_id,
                    request.limit,
                    authority,
                )
                .await
            }
            (None, Some(tenant)) => {
                workers::claim_for_tenant(
                    self,
                    &request.handler_name,
                    &request.worker_id,
                    tenant,
                    request.limit,
                    authority,
                )
                .await
            }
            (None, None) => {
                workers::claim(
                    self,
                    &request.handler_name,
                    &request.worker_id,
                    request.limit,
                    authority,
                )
                .await
            }
        }
    }
    async fn get_worker_delegation_context(
        &self,
        tenant: &TenantId,
        task_id: Uuid,
        claim: &WorkerClaim,
    ) -> Result<
        Option<orch8_types::delegation_definition::claim::DelegationClaimContext>,
        StorageError,
    > {
        delegation_claim_contexts::get(self, tenant, task_id, claim).await
    }
    async fn get_worker_callback(
        &self,
        tenant: Option<&TenantId>,
        token: &str,
    ) -> Result<Option<crate::worker_callback::WorkerCallbackBinding>, StorageError> {
        worker_callbacks::lookup(self, tenant, token).await
    }

    async fn get_worker_issued_claim(
        &self,
        tenant: Option<&TenantId>,
        task_id: Uuid,
        claim: &WorkerClaim,
    ) -> Result<Option<crate::worker_claim::WorkerIssuedClaim>, StorageError> {
        worker_claim::get(self, tenant, task_id, claim).await
    }

    async fn create_worker_task(&self, task: &WorkerTask) -> Result<(), StorageError> {
        workers::create(self, task).await
    }

    async fn prepare_worker_dispatch(
        &self,
        instance: &TaskInstance,
        block_id: &BlockId,
        selection: &crate::worker_invocation::WorkerDispatchSelection,
    ) -> Result<Option<crate::worker_invocation::WorkerDispatchFence>, StorageError> {
        worker_dispatch::prepare(self, instance, block_id, selection).await
    }

    async fn admit_worker_dispatch(
        &self,
        intent: &crate::worker_admission::WorkerDispatchIntent,
    ) -> Result<crate::worker_admission::WorkerDispatchPublication, StorageError> {
        worker_admission::create(self, intent).await
    }
    async fn list_worker_task_archive_page(
        &self,
        instance: &orch8_types::instance::TaskInstance,
        after: Option<uuid::Uuid>,
        limit: u32,
    ) -> Result<Vec<crate::restore::WorkerTaskArchive>, StorageError> {
        restore::worker_task_archive_page(self, instance, after, limit).await
    }

    async fn get_worker_dispatch_admission(
        &self,
        tenant_id: &TenantId,
        task_id: Uuid,
    ) -> Result<Option<crate::worker_admission::WorkerDispatchAdmission>, StorageError> {
        worker_admission::get(self, tenant_id, task_id).await
    }
    async fn create_worker_task_bound(
        &self,
        task: &WorkerTask,
        fence: &crate::worker_invocation::WorkerDispatchFence,
    ) -> Result<Option<Uuid>, StorageError> {
        worker_dispatch::create(self, task, fence).await
    }

    async fn get_worker_invocation(
        &self,
        tenant_id: &TenantId,
        task_id: Uuid,
    ) -> Result<Option<crate::worker_invocation::WorkerInvocation>, StorageError> {
        worker_invocations::get(self, tenant_id, task_id).await
    }

    async fn get_worker_task(&self, task_id: Uuid) -> Result<Option<WorkerTask>, StorageError> {
        workers::get(self, task_id).await
    }

    async fn claim_worker_tasks(
        &self,
        handler_name: &str,
        worker_id: &str,
        limit: u32,
    ) -> Result<Vec<WorkerTask>, StorageError> {
        workers::claim(self, handler_name, worker_id, limit, None)
            .await
            .map(crate::worker_claim::WorkerClaimBatch::into_tasks)
    }

    async fn claim_worker_tasks_for_tenant(
        &self,
        handler_name: &str,
        worker_id: &str,
        tenant_id: &orch8_types::TenantId,
        limit: u32,
    ) -> Result<Vec<WorkerTask>, StorageError> {
        workers::claim_for_tenant(self, handler_name, worker_id, tenant_id, limit, None)
            .await
            .map(crate::worker_claim::WorkerClaimBatch::into_tasks)
    }

    async fn claim_worker_tasks_matching(
        &self,
        handler_name: &str,
        worker_id: &str,
        tenant_id: Option<&orch8_types::TenantId>,
        queue_name: Option<&str>,
        capabilities: &orch8_types::continuity::RuntimeCapabilities,
        limit: u32,
    ) -> Result<Vec<WorkerTask>, StorageError> {
        workers::claim_matching(
            self,
            handler_name,
            worker_id,
            tenant_id,
            queue_name,
            crate::worker_claim::ClaimRuntime {
                capabilities,
                request: None,
            },
            limit,
        )
        .await
        .map(crate::worker_claim::WorkerClaimBatch::into_tasks)
    }

    async fn get_worker_accepted_outcome(
        &self,
        tenant_id: Option<&TenantId>,
        task_id: Uuid,
        claim: &WorkerClaim,
    ) -> Result<Option<crate::worker_outcome::WorkerAcceptedOutcome>, StorageError> {
        worker_outcome::get(self, tenant_id, task_id, claim).await
    }
    async fn claim_worker_outcome_recovery_page(
        &self,
        limit: u32,
    ) -> Result<Vec<crate::worker_outcome::WorkerOutcomeRecovery>, StorageError> {
        worker_outcome::recovery_page(self, limit).await
    }
    async fn apply_worker_outcome_integration(
        &self,
        integration: &crate::worker_outcome::WorkerOutcomeIntegration,
    ) -> Result<crate::worker_outcome::WorkerOutcomeApplication, StorageError> {
        worker_outcome::apply(self, integration).await
    }
    async fn accept_worker_completion(
        &self,
        task_id: Uuid,
        claim: &WorkerClaim,
        completion: &crate::worker_outcome::WorkerCompletion,
    ) -> Result<bool, StorageError> {
        workers::complete(self, task_id, claim, completion).await
    }

    async fn fail_worker_task(
        &self,
        task_id: Uuid,
        claim: &WorkerClaim,
        message: &str,
        retryable: bool,
    ) -> Result<bool, StorageError> {
        workers::fail(self, task_id, claim, message, retryable).await
    }

    async fn heartbeat_worker_task(
        &self,
        task_id: Uuid,
        claim: &WorkerClaim,
    ) -> Result<bool, StorageError> {
        workers::heartbeat(self, task_id, claim).await
    }

    async fn checkpoint_worker_task(
        &self,
        task_id: Uuid,
        claim: &WorkerClaim,
        expected_seq: u64,
        checkpoint: &serde_json::Value,
    ) -> Result<Option<u64>, StorageError> {
        workers::checkpoint(self, task_id, claim, expected_seq, checkpoint).await
    }

    async fn record_worker_task_attempt_event(
        &self,
        event: &WorkerTaskAttemptEvent,
    ) -> Result<(), StorageError> {
        workers::record_attempt_event(self, event).await
    }

    async fn list_worker_task_attempt_events(
        &self,
        task_id: Uuid,
        limit: u32,
    ) -> Result<Vec<WorkerTaskAttemptEvent>, StorageError> {
        workers::list_attempt_events(self, task_id, limit).await
    }

    async fn delete_worker_task(&self, task_id: Uuid) -> Result<(), StorageError> {
        workers::delete(self, task_id).await
    }

    async fn retry_worker_task(
        &self,
        old_task_id: Uuid,
        new_task: &WorkerTask,
        node_id: Option<ExecutionNodeId>,
        instance_id: InstanceId,
        fire_at: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        let mut tx = helpers::begin_immediate(&self.pool).await?;
        let result = async {
        let block: Option<String> =
            sqlx::query_scalar("SELECT block_id FROM worker_tasks WHERE id=?1 AND instance_id=?2")
                .bind(old_task_id.to_string())
                .bind(instance_id.to_string())
                .fetch_optional(&mut *tx)
                .await?;
        if new_task.instance_id != instance_id
            || block.as_deref() != Some(new_task.block_id.as_str())
        {
            return Err(StorageError::Conflict(
                "retry targets do not match the original worker dispatch".into(),
            ));
        }
        if let Some(nid) = node_id {
            let valid: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM execution_tree WHERE id=?1 AND instance_id=?2 AND block_id=?3)")
                .bind(nid.to_string()).bind(instance_id.to_string()).bind(new_task.block_id.as_str())
                .fetch_one(&mut *tx).await?;
            if !valid {
                return Err(StorageError::Conflict(
                    "retry node does not match the original worker dispatch".into(),
                ));
            }
        }

        let Some(source) = worker_invocations::source_on(&mut tx, &old_task_id.to_string()).await?
        else {
            return Err(StorageError::Conflict(
                "retry source invocation changed or is unknown".into(),
            ));
        };
        if !source.accepts_node(node_id) {
            return Err(StorageError::Conflict(
                "retry node differs from original invocation".into(),
            ));
        }
        source.validate_retry_task(new_task)?;

        sqlx::query("DELETE FROM worker_tasks WHERE id = ?1")
            .bind(old_task_id.to_string())
            .execute(&mut *tx)
            .await?;

        worker_invocations::reserve_retry_on(&mut tx, &source, new_task, node_id).await?;

        sqlx::query("UPDATE task_instances SET state = 'scheduled', next_fire_at = ?2, updated_at = ?3 WHERE id = ?1")
            .bind(instance_id.into_uuid().to_string())
            .bind(fire_at.to_rfc3339())
            .bind(chrono::Utc::now().to_rfc3339())
            .execute(&mut *tx)
            .await?;
        Ok(())
    }.await;
        finish_transaction(tx, result).await
    }

    async fn reap_stale_worker_tasks(
        &self,
        stale_threshold: Duration,
    ) -> Result<u64, StorageError> {
        workers::reap_stale(self, stale_threshold).await
    }

    async fn expire_timed_out_worker_tasks(&self) -> Result<u64, StorageError> {
        workers::expire_timed_out(self).await
    }

    async fn list_expired_worker_leases(
        &self,
        default_lease: Duration,
        limit: u32,
    ) -> Result<Vec<WorkerTask>, StorageError> {
        workers::list_expired_leases(self, default_lease, limit).await
    }

    async fn list_timed_out_worker_tasks(
        &self,
        limit: u32,
    ) -> Result<Vec<WorkerTask>, StorageError> {
        workers::list_timed_out(self, limit).await
    }

    async fn list_stranded_worker_dispatches(
        &self,
        created_before: chrono::DateTime<chrono::Utc>,
        limit: u32,
    ) -> Result<Vec<WorkerTask>, StorageError> {
        workers::list_stranded_dispatches(self, created_before, limit).await
    }

    async fn finalize_stranded_worker_dispatch(
        &self,
        task_id: Uuid,
        attempt: u16,
        effect: Option<&crate::worker_invocation::WorkerDispatchEffect>,
        continuity_epoch: Option<u64>,
    ) -> Result<bool, StorageError> {
        workers::finalize_stranded_dispatch(self, task_id, attempt, effect, continuity_epoch).await
    }

    async fn resolve_worker_task_with_evidence(
        &self,
        resolution: &orch8_types::worker::WorkerTaskResolution,
        evidence: &crate::worker_resolution::WorkerResolutionEvidence,
    ) -> Result<bool, StorageError> {
        workers::resolve(self, resolution, evidence).await
    }
    async fn get_worker_resolution_outcome_by_id(
        &self,
        tenant: &TenantId,
        id: Uuid,
    ) -> Result<Option<crate::worker_resolution::WorkerResolutionOutcome>, StorageError> {
        worker_resolution::get_by_id(self, tenant, id).await
    }
    async fn claim_worker_resolution_recovery_page(
        &self,
        limit: u32,
    ) -> Result<Vec<crate::worker_resolution_application::WorkerResolutionRecovery>, StorageError>
    {
        worker_resolution_application::recovery_page(self, limit).await
    }
    async fn apply_worker_resolution_integration(
        &self,
        plan: &crate::worker_resolution_application::WorkerResolutionIntegration,
    ) -> Result<crate::worker_resolution_application::WorkerResolutionApplication, StorageError>
    {
        worker_resolution_application::apply(self, plan).await
    }
    async fn get_worker_resolution_outcome(
        &self,
        tenant_id: Option<&TenantId>,
        task_id: Uuid,
        claim: Option<&WorkerClaim>,
    ) -> Result<Option<crate::worker_resolution::WorkerResolutionOutcome>, StorageError> {
        worker_resolution::get(self, tenant_id, task_id, claim).await
    }

    async fn cancel_worker_tasks_for_block(
        &self,
        instance_id: Uuid,
        block_id: &str,
    ) -> Result<u64, StorageError> {
        workers::cancel_for_block(self, instance_id, block_id).await
    }

    async fn cancel_worker_tasks_for_blocks_claimed(
        &self,
        instance_id: InstanceId,
        block_ids: &[String],
        claim_token: DateTime<Utc>,
    ) -> Result<Option<u64>, StorageError> {
        claimed_writes::cancel_worker_blocks(self, instance_id, block_ids, claim_token).await
    }

    async fn cancel_worker_tasks_for_blocks(
        &self,
        instance_id: Uuid,
        block_ids: &[String],
    ) -> Result<u64, StorageError> {
        workers::cancel_for_blocks(self, instance_id, block_ids).await
    }

    async fn held_worker_tasks_with_transport(
        &self,
        request: &crate::worker_claim::WorkerReconnectRequest,
        protocol: Option<
            &orch8_types::delegation_definition::protocol::DelegationProtocolCapabilities,
        >,
    ) -> Result<crate::worker_claim::WorkerClaimBatch, StorageError> {
        worker_claim::reconnect(self, request, protocol).await
    }

    async fn held_worker_tasks_for_reporter(
        &self,
        request: &crate::worker_claim::WorkerReconnectRequest,
    ) -> Result<Vec<WorkerTask>, StorageError> {
        Ok(worker_claim::reconnect(self, request, None)
            .await?
            .into_tasks())
    }

    async fn list_worker_tasks(
        &self,
        filter: &orch8_types::worker_filter::WorkerTaskFilter,
        pagination: &orch8_types::filter::Pagination,
    ) -> Result<Vec<WorkerTask>, StorageError> {
        workers::list(self, filter, pagination).await
    }

    async fn worker_task_stats(
        &self,
        tenant_id: Option<&orch8_types::ids::TenantId>,
        window_secs: Option<u32>,
    ) -> Result<orch8_types::worker_filter::WorkerTaskStats, StorageError> {
        workers::stats(self, tenant_id, window_secs).await
    }

    async fn pending_worker_task_depth(
        &self,
        limit: u32,
    ) -> Result<Vec<orch8_types::placement::QueueDepthRow>, StorageError> {
        placement::pending_depth(self, limit).await
    }

    // === Task Queue Routing ===

    async fn claim_worker_tasks_from_queue(
        &self,
        queue_name: &str,
        handler_name: &str,
        worker_id: &str,
        limit: u32,
    ) -> Result<Vec<WorkerTask>, StorageError> {
        misc::claim_worker_tasks_from_queue(self, queue_name, handler_name, worker_id, limit, None)
            .await
            .map(crate::worker_claim::WorkerClaimBatch::into_tasks)
    }

    async fn claim_worker_tasks_from_queue_for_tenant(
        &self,
        queue_name: &str,
        handler_name: &str,
        worker_id: &str,
        tenant_id: &orch8_types::TenantId,
        limit: u32,
    ) -> Result<Vec<WorkerTask>, StorageError> {
        misc::claim_worker_tasks_from_queue_for_tenant(
            self,
            queue_name,
            handler_name,
            worker_id,
            tenant_id,
            limit,
            None,
        )
        .await
        .map(crate::worker_claim::WorkerClaimBatch::into_tasks)
    }

    async fn record_worker_observation(
        &self,
        observation: &crate::worker_inventory::WorkerObservation<'_>,
    ) -> Result<(), StorageError> {
        worker_inventory::record(&self.pool, observation).await
    }

    async fn close_worker_observation(&self, session_id: Uuid) -> Result<(), StorageError> {
        worker_inventory::close(&self.pool, session_id).await
    }

    async fn worker_route_observations(
        &self,
        route: &crate::worker_inventory::WorkerRoute<'_>,
    ) -> Result<Vec<crate::worker_inventory::RouteObservation>, StorageError> {
        worker_inventory::route(&self.pool, route).await
    }

    async fn upsert_worker_registration(
        &self,
        registration: &orch8_types::worker::WorkerRegistration,
    ) -> Result<(), StorageError> {
        workers::upsert_registration(self, registration).await
    }

    async fn list_worker_registrations(
        &self,
        seen_within_secs: Option<i64>,
    ) -> Result<Vec<orch8_types::worker::WorkerRegistration>, StorageError> {
        workers::list_registrations(self, seen_within_secs).await
    }

    async fn claimed_task_counts_by_worker(
        &self,
        tenant_id: Option<&TenantId>,
    ) -> Result<Vec<(String, i64)>, StorageError> {
        workers::claimed_counts_by_worker(self, tenant_id).await
    }

    async fn park_webhook(
        &self,
        entry: &orch8_types::webhook_outbox::WebhookOutboxEntry,
    ) -> Result<(), StorageError> {
        webhook_outbox::park(self, entry).await
    }

    async fn list_webhook_outbox(
        &self,
        limit: u32,
    ) -> Result<Vec<orch8_types::webhook_outbox::WebhookOutboxEntry>, StorageError> {
        webhook_outbox::list(self, limit).await
    }

    async fn get_webhook_outbox(
        &self,
        id: Uuid,
    ) -> Result<Option<orch8_types::webhook_outbox::WebhookOutboxEntry>, StorageError> {
        webhook_outbox::get(self, id).await
    }

    async fn parked_webhook_inventory_page(
        &self,
        after: Option<Uuid>,
        limit: u32,
    ) -> Result<Vec<orch8_types::webhook_outbox::ParkedWebhookSummary>, StorageError> {
        webhook_outbox::inventory_page(self, after, limit).await
    }

    async fn list_parked_webhooks_for_delivery(
        &self,
        delivery_id: Uuid,
        limit: u32,
    ) -> Result<Vec<orch8_types::webhook_outbox::WebhookOutboxEntry>, StorageError> {
        webhook_outbox::list_for_delivery(self, delivery_id, limit).await
    }

    async fn discard_parked_webhook_outbox(&self, id: Uuid) -> Result<bool, StorageError> {
        webhook_outbox::discard_parked(self, id).await
    }

    async fn delete_webhook_outbox(&self, id: Uuid) -> Result<(), StorageError> {
        webhook_outbox::delete(self, id).await
    }

    async fn claim_due_webhook_outbox(
        &self,
        now: DateTime<Utc>,
        limit: u32,
    ) -> Result<Vec<orch8_types::webhook_outbox::WebhookOutboxEntry>, StorageError> {
        webhook_outbox::claim_due(self, now, limit).await
    }

    async fn claim_webhook_outbox_row(
        &self,
        id: Uuid,
        claimed_at: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        webhook_outbox::claim_row(self, id, claimed_at).await
    }

    async fn fail_webhook_outbox_attempt(
        &self,
        id: Uuid,
        last_error: &str,
        next_attempt_at: Option<DateTime<Utc>>,
    ) -> Result<(), StorageError> {
        webhook_outbox::fail_attempt(self, id, last_error, next_attempt_at).await
    }

    async fn fail_webhook_outbox_attempt_fenced(
        &self,
        id: Uuid,
        claimed_at: DateTime<Utc>,
        last_error: &str,
        next_attempt_at: Option<DateTime<Utc>>,
    ) -> Result<bool, StorageError> {
        webhook_outbox::fail_attempt_fenced(self, id, claimed_at, last_error, next_attempt_at).await
    }

    async fn complete_webhook_outbox_claim(
        &self,
        id: Uuid,
        claimed_at: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        webhook_outbox::complete_claim(self, id, claimed_at).await
    }

    async fn recover_stale_webhook_claims(
        &self,
        stale_before: DateTime<Utc>,
    ) -> Result<u64, StorageError> {
        webhook_outbox::recover_stale(self, stale_before).await
    }

    async fn delete_parked_webhook_outbox_before(
        &self,
        cutoff: DateTime<Utc>,
    ) -> Result<u64, StorageError> {
        webhook_outbox::delete_parked_before(self, cutoff).await
    }

    async fn record_webhook_attempt(
        &self,
        attempt: &orch8_types::webhook_delivery::WebhookDeliveryAttempt,
    ) -> Result<(), StorageError> {
        webhook_deliveries::record(self, attempt).await
    }

    async fn list_webhook_deliveries(
        &self,
        filter: &orch8_types::webhook_delivery::DeliveryFilter,
        limit: u32,
    ) -> Result<Vec<orch8_types::webhook_delivery::WebhookDeliverySummary>, StorageError> {
        webhook_deliveries::list_deliveries(self, filter, limit).await
    }

    async fn get_webhook_delivery_attempts(
        &self,
        delivery_id: Uuid,
    ) -> Result<Vec<orch8_types::webhook_delivery::WebhookDeliveryAttempt>, StorageError> {
        webhook_deliveries::get_attempts(self, delivery_id).await
    }

    async fn delete_webhook_attempts_before(
        &self,
        cutoff: chrono::DateTime<chrono::Utc>,
    ) -> Result<u64, StorageError> {
        webhook_deliveries::delete_before(self, cutoff).await
    }

    async fn create_queue_routing_rule(
        &self,
        rule: &orch8_types::queue_routing::QueueRoutingRule,
    ) -> Result<(), StorageError> {
        queue_routing::create(self, rule).await
    }

    async fn list_queue_routing_rules(
        &self,
        tenant_id: Option<&TenantId>,
        handler_name: Option<&str>,
    ) -> Result<Vec<orch8_types::queue_routing::QueueRoutingRule>, StorageError> {
        queue_routing::list(self, tenant_id, handler_name).await
    }

    async fn get_queue_routing_rule(
        &self,
        id: Uuid,
    ) -> Result<Option<orch8_types::queue_routing::QueueRoutingRule>, StorageError> {
        queue_routing::get(self, id).await
    }

    async fn delete_queue_routing_rule(&self, id: Uuid) -> Result<(), StorageError> {
        queue_routing::delete(self, id).await
    }

    async fn enqueue_worker_command(
        &self,
        command: &orch8_types::worker::WorkerCommand,
    ) -> Result<(), StorageError> {
        worker_commands::enqueue(self, command).await
    }

    async fn list_worker_commands(
        &self,
        worker_id: &str,
    ) -> Result<Vec<orch8_types::worker::WorkerCommand>, StorageError> {
        worker_commands::list(self, worker_id, None).await
    }

    async fn list_scoped_worker_commands(
        &self,
        worker_id: &str,
        tenant_id: &str,
    ) -> Result<Vec<orch8_types::worker::WorkerCommand>, StorageError> {
        worker_commands::list(self, worker_id, Some(tenant_id)).await
    }

    async fn delete_worker_command(&self, id: Uuid) -> Result<(), StorageError> {
        worker_commands::delete(self, id).await
    }

    async fn list_worker_version_rollouts(
        &self,
        tenant_id: Option<&str>,
    ) -> Result<Vec<orch8_types::worker::WorkerVersionRollout>, StorageError> {
        worker_version_pins::list_rollouts(self, tenant_id).await
    }

    async fn stage_worker_version_pin(
        &self,
        tenant_id: &str,
        handler_name: &str,
        min_version: &str,
    ) -> Result<orch8_types::worker::WorkerVersionRollout, StorageError> {
        worker_version_pins::stage(self, tenant_id, handler_name, min_version).await
    }

    async fn change_worker_version_rollout(
        &self,
        tenant_id: &str,
        handler_name: &str,
        revision: uuid::Uuid,
        action: orch8_types::worker::WorkerVersionRolloutAction,
    ) -> Result<Option<orch8_types::worker::WorkerVersionRollout>, StorageError> {
        worker_version_pins::change(self, tenant_id, handler_name, revision, action).await
    }

    async fn placement_queue_evidence(
        &self,
        tenant_id: &orch8_types::ids::TenantId,
    ) -> Result<Vec<orch8_types::placement::PlacementQueueEvidence>, StorageError> {
        placement::queue_evidence(self, tenant_id).await
    }

    async fn upsert_worker_version_pin(
        &self,
        pin: &orch8_types::worker::WorkerVersionPin,
    ) -> Result<(), StorageError> {
        worker_version_pins::upsert(self, pin).await
    }

    async fn get_worker_version_pin(
        &self,
        tenant_id: &str,
        handler_name: &str,
    ) -> Result<Option<orch8_types::worker::WorkerVersionPin>, StorageError> {
        worker_version_pins::get(self, tenant_id, handler_name).await
    }

    async fn list_worker_version_pins(
        &self,
        tenant_id: Option<&str>,
    ) -> Result<Vec<orch8_types::worker::WorkerVersionPin>, StorageError> {
        worker_version_pins::list(self, tenant_id).await
    }

    async fn delete_worker_version_pin(
        &self,
        tenant_id: &str,
        handler_name: &str,
    ) -> Result<(), StorageError> {
        worker_version_pins::delete(self, tenant_id, handler_name).await
    }

    async fn upsert_queue_dispatch(
        &self,
        config: &orch8_types::queue_dispatch::QueueDispatchConfig,
    ) -> Result<(), StorageError> {
        queue_dispatch::upsert(self, config).await
    }

    async fn set_queue_dispatch(
        &self,
        config: &orch8_types::queue_dispatch::QueueDispatchConfig,
        preserve_secret: bool,
    ) -> Result<orch8_types::queue_dispatch::QueueDispatchConfig, StorageError> {
        queue_dispatch::set(self, config, preserve_secret).await
    }

    async fn get_queue_dispatch(
        &self,
        tenant_id: &str,
        queue_name: &str,
    ) -> Result<Option<orch8_types::queue_dispatch::QueueDispatchConfig>, StorageError> {
        queue_dispatch::get(self, tenant_id, queue_name).await
    }

    async fn get_queue_dispatch_metadata(
        &self,
        tenant_id: &str,
        queue_name: &str,
    ) -> Result<Option<orch8_types::queue_dispatch::QueueDispatchConfig>, StorageError> {
        queue_dispatch::get_metadata(self, tenant_id, queue_name).await
    }

    async fn review_queue_dispatch(
        &self,
        tenant_id: &str,
        queue_name: &str,
    ) -> Result<Option<(orch8_types::queue_dispatch::QueueDispatchConfig, String)>, StorageError>
    {
        queue_dispatch::review(self, tenant_id, queue_name).await
    }

    async fn set_reviewed_queue_dispatch(
        &self,
        config: &orch8_types::queue_dispatch::QueueDispatchConfig,
        preserve_secret: bool,
        expected_revision: Option<&str>,
    ) -> Result<Option<orch8_types::queue_dispatch::QueueDispatchConfig>, StorageError> {
        queue_dispatch::set_reviewed(self, config, preserve_secret, expected_revision).await
    }

    async fn delete_reviewed_queue_dispatch(
        &self,
        tenant_id: &str,
        queue_name: &str,
        expected_revision: &str,
    ) -> Result<bool, StorageError> {
        queue_dispatch::delete_reviewed(self, tenant_id, queue_name, expected_revision).await
    }

    async fn list_queue_dispatch(
        &self,
        tenant_id: Option<&str>,
    ) -> Result<Vec<orch8_types::queue_dispatch::QueueDispatchConfig>, StorageError> {
        queue_dispatch::list(self, tenant_id).await
    }

    async fn delete_queue_dispatch(
        &self,
        tenant_id: &str,
        queue_name: &str,
    ) -> Result<(), StorageError> {
        queue_dispatch::delete(self, tenant_id, queue_name).await
    }

    async fn append_step_logs(
        &self,
        instance_id: InstanceId,
        block_id: &BlockId,
        entries: &[orch8_types::step_log::StepLogEntry],
    ) -> Result<(), StorageError> {
        step_logs::append(self, instance_id, block_id, entries).await
    }

    async fn list_step_logs(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<orch8_types::step_log::StepLog>, StorageError> {
        step_logs::list(self, instance_id).await
    }
}

// ============================================================================
// Sub-trait 7: SchedulingStore
// ============================================================================

#[async_trait]
impl crate::SchedulingStore for SqliteStorage {
    // === Cron Schedules ===

    async fn create_cron_schedule(&self, schedule: &CronSchedule) -> Result<(), StorageError> {
        cron::create(self, schedule).await
    }

    async fn import_cron_migration(
        &self,
        snapshot: &orch8_types::cron::CronMigrationSnapshot,
        schedule: &CronSchedule,
        epoch: i64,
        digest: &str,
    ) -> Result<(), StorageError> {
        cron::import_migration(self, snapshot, schedule, epoch, digest).await
    }

    async fn get_cron_schedule(&self, id: Uuid) -> Result<Option<CronSchedule>, StorageError> {
        cron::get(self, id).await
    }

    async fn list_all_cron_schedules(
        &self,
        tenant_id: Option<&TenantId>,
    ) -> Result<Vec<CronSchedule>, StorageError> {
        cron::list_all(self, tenant_id).await
    }

    async fn list_cron_schedules(
        &self,
        tenant_id: Option<&TenantId>,
        limit: u32,
    ) -> Result<Vec<CronSchedule>, StorageError> {
        cron::list(self, tenant_id, limit).await
    }

    async fn list_cron_schedules_page(
        &self,
        tenant_id: Option<&TenantId>,
        before: Option<Uuid>,
        filter: &orch8_types::cron::CronInventoryFilter,
        limit: u32,
    ) -> Result<Vec<CronSchedule>, StorageError> {
        cron::list_page(self, tenant_id, before, filter, limit).await
    }

    async fn update_cron_schedule(&self, schedule: &CronSchedule) -> Result<(), StorageError> {
        cron::update(self, schedule).await
    }

    async fn delete_cron_schedule(&self, id: Uuid) -> Result<(), StorageError> {
        cron::delete(self, id).await
    }

    async fn review_cron_schedule(&self, id: Uuid) -> Result<Option<CronSchedule>, StorageError> {
        cron::get(self, id).await
    }

    async fn update_reviewed_cron_schedule(
        &self,
        schedule: &CronSchedule,
        revision: &str,
    ) -> Result<Option<CronSchedule>, StorageError> {
        cron::update_reviewed(self, schedule, revision).await
    }

    async fn delete_reviewed_cron_schedule(
        &self,
        id: Uuid,
        tenant_id: &TenantId,
        revision: &str,
    ) -> Result<bool, StorageError> {
        cron::delete_reviewed(self, id, tenant_id, revision).await
    }

    async fn claim_due_cron_schedules(
        &self,
        now: DateTime<Utc>,
    ) -> Result<Vec<CronSchedule>, StorageError> {
        cron::claim_due(self, now).await
    }

    async fn advance_claimed_cron_schedule(
        &self,
        claimed: &CronSchedule,
        finished_at: DateTime<Utc>,
        next_fire_at: DateTime<Utc>,
        skipped: bool,
    ) -> Result<bool, StorageError> {
        cron::advance_claimed(self, claimed, finished_at, next_fire_at, skipped).await
    }

    async fn update_cron_fire_times(
        &self,
        id: Uuid,
        last_triggered_at: DateTime<Utc>,
        next_fire_at: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        cron::update_fire_times(self, id, last_triggered_at, next_fire_at).await
    }

    async fn record_cron_skip(
        &self,
        id: Uuid,
        now: DateTime<Utc>,
        next_fire_at: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        cron::record_skip(self, id, now, next_fire_at).await
    }

    async fn active_instance_ids_for_cron(
        &self,
        cron_id: Uuid,
        limit: u32,
    ) -> Result<Vec<InstanceId>, StorageError> {
        cron::active_instance_ids_for_cron(self, cron_id, limit).await
    }

    // === Rate Limits ===

    async fn check_rate_limit(
        &self,
        tenant_id: &TenantId,
        resource_key: &ResourceKey,
        now: DateTime<Utc>,
    ) -> Result<RateLimitCheck, StorageError> {
        rate_limits::check_rate_limit(self, tenant_id, resource_key, now).await
    }

    async fn upsert_rate_limit(&self, limit: &RateLimit) -> Result<(), StorageError> {
        rate_limits::upsert_rate_limit(self, limit).await
    }

    async fn get_placement_policies(
        &self,
        tenant_id: &TenantId,
    ) -> Result<orch8_types::placement::PlacementPolicies, StorageError> {
        placement::get_policies(self, tenant_id).await
    }

    async fn put_placement_policies(
        &self,
        tenant_id: &TenantId,
        policies: &orch8_types::placement::PlacementPolicies,
    ) -> Result<(), StorageError> {
        placement::put_policies(self, tenant_id, policies).await
    }

    async fn upsert_rate_budget(
        &self,
        budget: &orch8_types::placement::RateBudget,
    ) -> Result<orch8_types::placement::RateBudget, StorageError> {
        placement::upsert_budget(self, budget).await
    }

    async fn list_rate_budgets(
        &self,
        tenant_id: &TenantId,
    ) -> Result<Vec<orch8_types::placement::RateBudget>, StorageError> {
        placement::list_budgets(self, tenant_id).await
    }

    async fn get_rate_budget(
        &self,
        tenant_id: &TenantId,
        key: &str,
    ) -> Result<Option<orch8_types::placement::RateBudget>, StorageError> {
        placement::get_budget(self, tenant_id, key).await
    }

    async fn change_rate_budget(
        &self,
        tenant_id: &TenantId,
        key: &str,
        change: orch8_types::placement::RateBudgetChange,
        now: DateTime<Utc>,
    ) -> Result<Option<orch8_types::placement::RateBudget>, StorageError> {
        placement::change_budget(self, tenant_id, key, change, now).await
    }

    async fn delete_rate_budget(
        &self,
        tenant_id: &TenantId,
        key: &str,
    ) -> Result<bool, StorageError> {
        placement::delete_budget(self, tenant_id, key).await
    }

    async fn take_rate_budget_token(
        &self,
        tenant_id: &TenantId,
        key: &str,
        now: DateTime<Utc>,
    ) -> Result<orch8_types::placement::RateBudgetCheck, StorageError> {
        placement::take_budget_token(self, tenant_id, key, now).await
    }
}

// ============================================================================
// Sub-trait 8: AdminStore
// ============================================================================

#[async_trait]
impl crate::AdminStore for SqliteStorage {
    // === Sessions ===

    async fn create_session(
        &self,
        session: &orch8_types::session::Session,
    ) -> Result<(), StorageError> {
        sessions::create(self, session).await
    }

    async fn get_session(
        &self,
        id: Uuid,
    ) -> Result<Option<orch8_types::session::Session>, StorageError> {
        sessions::get(self, id).await
    }

    async fn get_session_by_key(
        &self,
        tenant_id: &TenantId,
        session_key: &str,
    ) -> Result<Option<orch8_types::session::Session>, StorageError> {
        sessions::get_by_key(self, tenant_id, session_key).await
    }

    async fn list_session_summaries(
        &self,
        tenant_id: &TenantId,
        before: Option<Uuid>,
        search: Option<&str>,
        state: Option<orch8_types::session::SessionState>,
        limit: u32,
    ) -> Result<Vec<orch8_types::session::SessionSummary>, StorageError> {
        sessions::list_summaries(self, tenant_id, before, search, state, limit).await
    }

    async fn update_session_data(
        &self,
        id: Uuid,
        data: &serde_json::Value,
    ) -> Result<(), StorageError> {
        sessions::update_data(self, id, data).await
    }

    async fn update_session_state(
        &self,
        id: Uuid,
        state: orch8_types::session::SessionState,
    ) -> Result<(), StorageError> {
        sessions::update_state(self, id, state).await
    }

    async fn list_session_execution_summaries(
        &self,
        filter: &orch8_types::session::SessionExecutionFilter<'_>,
    ) -> Result<Vec<orch8_types::session::SessionExecutionSummary>, StorageError> {
        sessions::list_execution_summaries(self, filter).await
    }

    async fn list_session_instances(
        &self,
        session_id: Uuid,
    ) -> Result<Vec<TaskInstance>, StorageError> {
        sessions::list_instances(self, session_id).await
    }

    // === Plugins ===

    async fn create_plugin(
        &self,
        plugin: &orch8_types::plugin::PluginDef,
    ) -> Result<(), StorageError> {
        plugins::create(self, plugin).await
    }

    async fn get_plugin(
        &self,
        tenant_id: Option<&TenantId>,
        name: &str,
    ) -> Result<Option<orch8_types::plugin::PluginDef>, StorageError> {
        plugins::get(self, tenant_id, name).await
    }

    async fn list_plugins(
        &self,
        tenant_id: Option<&TenantId>,
    ) -> Result<Vec<orch8_types::plugin::PluginDef>, StorageError> {
        plugins::list(self, tenant_id).await
    }

    async fn update_plugin(
        &self,
        plugin: &orch8_types::plugin::PluginDef,
    ) -> Result<(), StorageError> {
        plugins::update(self, plugin).await
    }

    async fn delete_plugin(&self, name: &str) -> Result<(), StorageError> {
        plugins::delete(self, name).await
    }

    async fn delete_plugin_exact(&self, tenant_id: &str, name: &str) -> Result<(), StorageError> {
        plugins::delete_exact(self, tenant_id, name).await
    }

    // === Triggers ===

    async fn create_trigger(
        &self,
        trigger: &orch8_types::trigger::TriggerDef,
    ) -> Result<(), StorageError> {
        triggers::create(self, trigger).await
    }

    async fn get_trigger(
        &self,
        tenant_id: Option<&TenantId>,
        slug: &str,
    ) -> Result<Option<orch8_types::trigger::TriggerDef>, StorageError> {
        triggers::get(self, tenant_id, slug).await
    }

    async fn list_triggers(
        &self,
        tenant_id: Option<&TenantId>,
        limit: u32,
    ) -> Result<Vec<orch8_types::trigger::TriggerDef>, StorageError> {
        triggers::list(self, tenant_id, limit).await
    }

    async fn list_trigger_inventory(
        &self,
        tenant: &TenantId,
        after: Option<&str>,
        search: Option<&str>,
        limit: u32,
    ) -> Result<Vec<orch8_types::trigger::TriggerInventoryEntry>, StorageError> {
        triggers::list_inventory(self, tenant, after, search, limit).await
    }

    async fn list_all_triggers(
        &self,
        tenant_id: Option<&TenantId>,
    ) -> Result<Vec<orch8_types::trigger::TriggerDef>, StorageError> {
        triggers::list_all(self, tenant_id).await
    }

    async fn update_trigger(
        &self,
        trigger: &orch8_types::trigger::TriggerDef,
    ) -> Result<(), StorageError> {
        triggers::update(self, trigger).await
    }

    async fn update_trigger_cas(
        &self,
        trigger: &orch8_types::trigger::TriggerDef,
        expected_updated_at: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, StorageError> {
        triggers::update_cas(self, trigger, expected_updated_at).await
    }
    async fn delete_trigger_cas(
        &self,
        trigger: &orch8_types::trigger::TriggerDef,
    ) -> Result<bool, StorageError> {
        triggers::delete_cas(self, trigger).await
    }

    async fn delete_trigger(&self, slug: &str) -> Result<(), StorageError> {
        triggers::delete(self, slug).await
    }

    async fn claim_webhook_nonce(
        &self,
        slug: &str,
        nonce: &str,
        expires_at: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, StorageError> {
        triggers::claim_nonce(self, slug, nonce, expires_at).await
    }

    async fn create_approval_tokens(
        &self,
        tokens: &[orch8_types::approval_link::ApprovalActionToken],
    ) -> Result<(), StorageError> {
        approval_tokens::create(self, tokens).await
    }

    async fn get_approval_token(
        &self,
        token_hash: &str,
    ) -> Result<Option<orch8_types::approval_link::ApprovalActionToken>, StorageError> {
        approval_tokens::get(self, token_hash).await
    }

    async fn consume_approval_token(
        &self,
        token_hash: &str,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Option<orch8_types::approval_link::ApprovalActionToken>, StorageError> {
        approval_tokens::consume(self, token_hash, now).await
    }

    async fn has_live_approval_tokens(
        &self,
        instance_id: orch8_types::ids::InstanceId,
        block_id: &orch8_types::ids::BlockId,
        channel: orch8_types::approval_link::ApprovalChannel,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, StorageError> {
        approval_tokens::has_live(self, instance_id, block_id, channel, now).await
    }

    async fn create_progress_share(
        &self,
        share: &orch8_types::progress_share::ProgressShare,
    ) -> Result<(), StorageError> {
        progress_shares::create(self, share).await
    }

    async fn get_progress_share_by_hash(
        &self,
        token_hash: &str,
    ) -> Result<Option<orch8_types::progress_share::ProgressShare>, StorageError> {
        progress_shares::get_by_hash(self, token_hash).await
    }

    async fn list_progress_shares(
        &self,
        tenant_id: &orch8_types::ids::TenantId,
        instance_id: orch8_types::ids::InstanceId,
    ) -> Result<Vec<orch8_types::progress_share::ProgressShare>, StorageError> {
        progress_shares::list(self, tenant_id, instance_id).await
    }

    async fn revoke_progress_share(
        &self,
        tenant_id: &orch8_types::ids::TenantId,
        instance_id: orch8_types::ids::InstanceId,
        share_id: uuid::Uuid,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, StorageError> {
        progress_shares::revoke(self, tenant_id, instance_id, share_id, now).await
    }

    async fn create_alert_rule(
        &self,
        rule: &orch8_types::alert::AlertRule,
    ) -> Result<(), StorageError> {
        alert_rules::create(self, rule).await
    }

    async fn get_alert_rule(
        &self,
        tenant_id: Option<&orch8_types::ids::TenantId>,
        id: uuid::Uuid,
    ) -> Result<Option<orch8_types::alert::AlertRule>, StorageError> {
        alert_rules::get(self, tenant_id, id).await
    }

    async fn list_alert_rules(
        &self,
        tenant_id: Option<&orch8_types::ids::TenantId>,
        limit: u32,
    ) -> Result<Vec<orch8_types::alert::AlertRule>, StorageError> {
        alert_rules::list(self, tenant_id, limit).await
    }

    async fn list_all_alert_rules(
        &self,
        tenant_id: Option<&orch8_types::ids::TenantId>,
    ) -> Result<Vec<orch8_types::alert::AlertRule>, StorageError> {
        alert_rules::list_all(self, tenant_id).await
    }

    async fn update_alert_rule(
        &self,
        rule: &orch8_types::alert::AlertRule,
    ) -> Result<bool, StorageError> {
        alert_rules::update(self, rule).await
    }

    async fn delete_alert_rule(
        &self,
        tenant_id: &orch8_types::ids::TenantId,
        id: uuid::Uuid,
    ) -> Result<bool, StorageError> {
        alert_rules::delete(self, tenant_id, id).await
    }

    async fn get_alert_rule_state(
        &self,
        rule_id: uuid::Uuid,
    ) -> Result<Option<orch8_types::alert::AlertRuleState>, StorageError> {
        alert_rules::get_state(self, rule_id).await
    }

    async fn cas_alert_rule_state(
        &self,
        state: &orch8_types::alert::AlertRuleState,
        expected_version: i64,
    ) -> Result<bool, StorageError> {
        alert_rules::cas_state(self, state, expected_version).await
    }

    async fn get_trigger_poll_state(
        &self,
        slug: &str,
    ) -> Result<Option<orch8_types::trigger::TriggerPollState>, StorageError> {
        triggers::get_poll_state(self, slug).await
    }

    async fn upsert_trigger_poll_state(
        &self,
        state: &orch8_types::trigger::TriggerPollState,
    ) -> Result<(), StorageError> {
        triggers::upsert_poll_state(self, state).await
    }

    async fn try_acquire_trigger_poll_lease(
        &self,
        slug: &str,
        owner: &str,
        now: chrono::DateTime<chrono::Utc>,
        lease_until: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, StorageError> {
        triggers::try_acquire_poll_lease(self, slug, owner, now, lease_until).await
    }

    // === Credentials ===

    async fn create_credential(
        &self,
        credential: &orch8_types::credential::CredentialDef,
    ) -> Result<(), StorageError> {
        credentials::create(self, credential).await
    }

    async fn get_credential(
        &self,
        tenant_id: Option<&TenantId>,
        id: &str,
    ) -> Result<Option<orch8_types::credential::CredentialDef>, StorageError> {
        credentials::get(self, tenant_id, id).await
    }

    async fn get_credential_for_claim(
        &self,
        instance_id: InstanceId,
        tenant_id: &TenantId,
        token: DateTime<Utc>,
        id: &str,
    ) -> Result<crate::ClaimedRead<Option<orch8_types::credential::CredentialDef>>, StorageError>
    {
        credentials::get_for_claim(self, instance_id, tenant_id, token, id).await
    }

    async fn credential_inventory_page(
        &self,
        tenant_id: Option<&TenantId>,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<orch8_types::credential::CredentialInventoryEntry>, StorageError> {
        credentials::inventory_page(self, tenant_id, after, limit).await
    }

    async fn list_all_credentials(
        &self,
        tenant_id: Option<&TenantId>,
    ) -> Result<Vec<orch8_types::credential::CredentialDef>, StorageError> {
        credentials::list_all(self, tenant_id).await
    }

    async fn list_credentials(
        &self,
        tenant_id: Option<&TenantId>,
        limit: u32,
    ) -> Result<Vec<orch8_types::credential::CredentialDef>, StorageError> {
        credentials::list(self, tenant_id, limit).await
    }

    async fn update_credential(
        &self,
        credential: &orch8_types::credential::CredentialDef,
    ) -> Result<(), StorageError> {
        credentials::update(self, credential).await
    }

    async fn update_credential_cas(
        &self,
        credential: &orch8_types::credential::CredentialDef,
        expected_updated_at: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, StorageError> {
        credentials::update_cas(self, credential, expected_updated_at).await
    }

    async fn claim_credential_refresh(
        &self,
        id: &str,
        now: chrono::DateTime<chrono::Utc>,
        lease_until: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, StorageError> {
        credentials::claim_refresh(self, id, now, lease_until).await
    }

    async fn record_credential_refresh_failure(
        &self,
        id: &str,
        now: chrono::DateTime<chrono::Utc>,
        backoff: fn(u32) -> chrono::TimeDelta,
    ) -> Result<u32, StorageError> {
        credentials::record_refresh_failure(self, id, now, backoff).await
    }

    async fn reset_credential_refresh_failures(&self, id: &str) -> Result<(), StorageError> {
        credentials::reset_refresh_failures(self, id).await
    }

    async fn delete_credential(&self, id: &str) -> Result<(), StorageError> {
        credentials::delete(self, id).await
    }

    async fn list_credentials_due_for_refresh(
        &self,
        threshold: std::time::Duration,
    ) -> Result<Vec<orch8_types::credential::CredentialDef>, StorageError> {
        credentials::list_due_for_refresh(self, threshold).await
    }

    // === API keys ===

    async fn create_api_key(
        &self,
        key: &orch8_types::api_key::ApiKeyRecord,
    ) -> Result<(), StorageError> {
        api_keys::create(self, key).await
    }

    async fn lookup_api_key_by_hash(
        &self,
        key_hash: &str,
    ) -> Result<Option<orch8_types::api_key::ApiKeyRecord>, StorageError> {
        api_keys::lookup_by_hash(self, key_hash).await
    }

    async fn list_api_keys(
        &self,
        tenant_id: &TenantId,
    ) -> Result<Vec<orch8_types::api_key::ApiKeyRecord>, StorageError> {
        api_keys::list(self, tenant_id).await
    }

    async fn get_api_key_metadata(
        &self,
        tenant_id: &TenantId,
        id: &str,
    ) -> Result<Option<orch8_types::api_key::ApiKeyMetadata>, StorageError> {
        api_keys::metadata(self, tenant_id, id).await
    }

    async fn api_key_inventory_page(
        &self,
        tenant_id: &TenantId,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<orch8_types::api_key::ApiKeyMetadata>, StorageError> {
        api_keys::inventory_page(self, tenant_id, after, limit).await
    }

    async fn revoke_tenant_api_key(
        &self,
        tenant_id: &TenantId,
        id: &str,
    ) -> Result<bool, StorageError> {
        api_keys::revoke_tenant(self, tenant_id, id).await
    }

    async fn revoke_api_key(&self, id: &str) -> Result<bool, StorageError> {
        api_keys::revoke(self, id).await
    }

    async fn touch_api_key(
        &self,
        id: &str,
        at: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), StorageError> {
        api_keys::touch(self, id, at).await
    }

    // === Cluster ===

    async fn register_node(
        &self,
        node: &orch8_types::cluster::ClusterNode,
    ) -> Result<(), StorageError> {
        cluster::register(self, node).await
    }

    async fn heartbeat_node(&self, node_id: Uuid) -> Result<(), StorageError> {
        cluster::heartbeat(self, node_id).await
    }

    async fn record_wasm_revision_ready(
        &self,
        node: Uuid,
        revision: orch8_types::ids::SequenceId,
        ready_until: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), StorageError> {
        cluster::record_wasm_revision_ready(self, node, revision, ready_until).await
    }

    async fn list_wasm_ready_nodes(
        &self,
        revision: orch8_types::ids::SequenceId,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Vec<Uuid>, StorageError> {
        cluster::list_wasm_ready_nodes(self, revision, now).await
    }

    async fn list_wasm_executor_readiness(
        &self,
        revision: orch8_types::ids::SequenceId,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Vec<crate::WasmExecutorReadiness>, StorageError> {
        cluster::list_wasm_executor_readiness(self, revision, now).await
    }

    async fn drain_node(&self, node_id: Uuid) -> Result<(), StorageError> {
        cluster::drain(self, node_id).await
    }

    async fn deregister_node(&self, node_id: Uuid) -> Result<(), StorageError> {
        cluster::deregister(self, node_id).await
    }

    async fn list_nodes(&self) -> Result<Vec<orch8_types::cluster::ClusterNode>, StorageError> {
        cluster::list(self).await
    }

    async fn should_drain(&self, node_id: Uuid) -> Result<bool, StorageError> {
        cluster::should_drain(self, node_id).await
    }

    async fn reap_stale_nodes(
        &self,
        stale_threshold: std::time::Duration,
    ) -> Result<u64, StorageError> {
        cluster::reap_stale(self, stale_threshold).await
    }

    // === Circuit Breakers ===

    async fn upsert_circuit_breaker(
        &self,
        state: &orch8_types::circuit_breaker::CircuitBreakerState,
    ) -> Result<(), StorageError> {
        circuit_breakers::upsert(self, state).await
    }

    async fn list_open_circuit_breakers(
        &self,
    ) -> Result<Vec<orch8_types::circuit_breaker::CircuitBreakerState>, StorageError> {
        circuit_breakers::list_open(self).await
    }

    async fn delete_circuit_breaker(
        &self,
        tenant_id: &TenantId,
        handler: &str,
    ) -> Result<(), StorageError> {
        circuit_breakers::delete(self, tenant_id, handler).await
    }

    // === Audit Log ===

    async fn append_audit_log(
        &self,
        entry: &orch8_types::audit::AuditLogEntry,
    ) -> Result<(), StorageError> {
        audit::append(self, entry).await
    }

    async fn get_bounded_workbench_events(
        &self,
        instance: InstanceId,
        tenant: &TenantId,
        after: Option<crate::workbench::EventKey>,
        limit: u32,
    ) -> Result<Option<Vec<crate::workbench::EventRow>>, StorageError> {
        let rows = sqlx::query_as::<_, crate::workbench::EventRecord>(
            crate::workbench::SQLITE_EVENT_PAGE_QUERY,
        )
        .bind(instance.to_string())
        .bind(after.map(|key| helpers::ts(key.timestamp)))
        .bind(after.map(|key| key.rank))
        .bind(after.map(|key| key.id.to_string()))
        .bind(i64::from(limit))
        .bind(tenant.as_str())
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(crate::workbench::EventRecord::into_event)
            .collect::<Result<Vec<_>, _>>()
            .map(Some)
    }

    async fn list_audit_log(
        &self,
        instance_id: InstanceId,
        limit: u32,
    ) -> Result<Vec<orch8_types::audit::AuditLogEntry>, StorageError> {
        audit::list_by_instance(self, instance_id, limit).await
    }

    async fn list_audit_log_by_tenant(
        &self,
        tenant_id: &TenantId,
        limit: u32,
    ) -> Result<Vec<orch8_types::audit::AuditLogEntry>, StorageError> {
        audit::list_by_tenant(self, tenant_id, limit).await
    }

    async fn list_tenant_changes(
        &self,
        tenant_id: &TenantId,
        after: Option<orch8_types::audit::ChangeCursor>,
        limit: u32,
    ) -> Result<Vec<orch8_types::audit::AuditLogEntry>, StorageError> {
        audit::list_changes(self, tenant_id, after, limit).await
    }

    // === Rollback policies ===

    async fn create_rollback_policy(
        &self,
        tenant_id: &str,
        sequence_name: &str,
        error_rate_threshold: f64,
        time_window_secs: i32,
        cooldown_secs: Option<i32>,
        confirmation_window_secs: Option<i32>,
        webhook_url: Option<&str>,
    ) -> Result<(), StorageError> {
        self.save_rollback_policy(
            tenant_id,
            sequence_name,
            crate::RollbackPolicyUpdate {
                error_rate_threshold,
                time_window_secs,
                cooldown_secs,
                confirmation_window_secs,
                webhook_url,
                min_samples: None,
            },
        )
        .await
        .map(|_| ())
    }

    async fn save_rollback_policy(
        &self,
        tenant_id: &str,
        sequence_name: &str,
        update: crate::RollbackPolicyUpdate<'_>,
    ) -> Result<orch8_types::rollback::RollbackPolicy, StorageError> {
        rollback::save_rollback_policy(self, tenant_id, sequence_name, update).await
    }

    async fn get_rollback_policy(
        &self,
        tenant_id: &str,
        sequence_name: &str,
    ) -> Result<Option<orch8_types::rollback::RollbackPolicy>, StorageError> {
        rollback::get_rollback_policy(self, tenant_id, sequence_name).await
    }

    async fn list_rollback_policies(
        &self,
        tenant_id: Option<&str>,
        limit: u32,
    ) -> Result<Vec<orch8_types::rollback::RollbackPolicy>, StorageError> {
        rollback::list_rollback_policies(self, tenant_id, limit).await
    }

    async fn delete_rollback_policy(
        &self,
        tenant_id: &str,
        sequence_name: &str,
    ) -> Result<(), StorageError> {
        rollback::delete_rollback_policy(self, tenant_id, sequence_name).await
    }

    async fn record_rollback(
        &self,
        tenant_id: &str,
        sequence_name: &str,
        error_rate: f64,
        threshold: f64,
        reason: &str,
    ) -> Result<(), StorageError> {
        rollback::record_rollback(
            self,
            tenant_id,
            sequence_name,
            error_rate,
            threshold,
            reason,
        )
        .await
    }

    async fn query_error_stats(
        &self,
        tenant_id: &str,
        sequence_name: &str,
        window_secs: i64,
    ) -> Result<(i64, i64), StorageError> {
        rollback::query_error_stats(self, tenant_id, sequence_name, window_secs).await
    }

    async fn set_rollback_min_samples(
        &self,
        tenant_id: &str,
        sequence_name: &str,
        min_samples: i32,
    ) -> Result<(), StorageError> {
        rollback::set_rollback_min_samples(self, tenant_id, sequence_name, min_samples).await
    }

    async fn query_error_rate(
        &self,
        tenant_id: &str,
        sequence_name: &str,
        window_secs: i64,
    ) -> Result<Option<f64>, StorageError> {
        rollback::query_error_rate(self, tenant_id, sequence_name, window_secs).await
    }

    async fn list_rollback_history(
        &self,
        tenant_id: Option<&str>,
        sequence_name: Option<&str>,
        limit: u32,
    ) -> Result<Vec<orch8_types::rollback::RollbackHistory>, StorageError> {
        rollback::list_rollback_history(self, tenant_id, sequence_name, limit).await
    }

    // === Health ===

    async fn ping(&self) -> Result<(), StorageError> {
        misc::ping(self).await
    }
}

// ============================================================================
// Sub-trait 9: TelemetryStore
// ============================================================================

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
        telemetry::ingest_telemetry_event(
            self,
            event_type,
            payload,
            device_id,
            os_name,
            os_version,
            app_version,
            sdk_version,
            tenant_id,
            created_at,
        )
        .await
    }

    async fn record_usage_event(&self, event: &crate::UsageEvent) -> Result<(), StorageError> {
        telemetry::record_usage_event(self, event).await
    }

    async fn query_usage(
        &self,
        tenant_id: &str,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> Result<Vec<crate::UsageAggregate>, StorageError> {
        telemetry::query_usage(self, tenant_id, start, end).await
    }

    async fn query_instance_usage_totals(
        &self,
        instance_id: InstanceId,
    ) -> Result<(i64, i64), StorageError> {
        telemetry::query_instance_usage_totals(self, instance_id).await
    }

    async fn ingest_telemetry_events_batch(
        &self,
        events: &[crate::TelemetryEvent],
    ) -> Result<u64, StorageError> {
        telemetry::ingest_telemetry_events_batch(self, events).await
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
        telemetry::ingest_telemetry_error(
            self,
            error_type,
            message,
            stack_trace,
            device_id,
            os_name,
            os_version,
            app_version,
            sdk_version,
            tenant_id,
            instance_id,
            sequence_name,
        )
        .await
    }

    async fn query_telemetry_dashboard(
        &self,
        query_type: &str,
        tenant_id: &str,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> Result<Vec<(String, i64)>, StorageError> {
        telemetry::query_telemetry_dashboard(self, query_type, tenant_id, start, end).await
    }

    async fn delete_old_telemetry_events(
        &self,
        older_than: DateTime<Utc>,
        limit: u32,
    ) -> Result<u64, StorageError> {
        telemetry::delete_old_telemetry_events(self, older_than, limit).await
    }
}

// ============================================================================
// Sub-trait 10: ResourceStore
// ============================================================================

#[async_trait]
impl crate::ResourceStore for SqliteStorage {
    // === Artifacts ===

    fn artifacts_enabled(&self) -> bool {
        self.artifact_store.is_some()
    }

    async fn put_artifact(
        &self,
        instance_id: InstanceId,
        content_type: &str,
        bytes: bytes::Bytes,
    ) -> Result<orch8_types::artifact::ArtifactRef, StorageError> {
        crate::artifacts::require_store(self.artifact_store.as_ref())?
            .put(&instance_id.to_string(), content_type, bytes)
            .await
    }

    async fn put_artifact_with_id(
        &self,
        instance_id: InstanceId,
        artifact_id: Uuid,
        content_type: &str,
        bytes: bytes::Bytes,
    ) -> Result<orch8_types::artifact::ArtifactRef, StorageError> {
        crate::artifacts::require_store(self.artifact_store.as_ref())?
            .put_with_id(&instance_id.to_string(), artifact_id, content_type, bytes)
            .await
    }

    async fn get_artifact(&self, key: &str) -> Result<Option<Vec<u8>>, StorageError> {
        crate::artifacts::require_store(self.artifact_store.as_ref())?
            .get(key)
            .await
    }

    async fn put_shared_wasm_module(
        &self,
        tenant: &str,
        digest: &orch8_types::plugin::WasmArtifactDigest,
        bytes: bytes::Bytes,
    ) -> Result<(), StorageError> {
        wasm_gc::put(self, tenant, digest, bytes).await
    }

    async fn collect_unused_wasm_modules(
        &self,
        tenant: &TenantId,
        before: chrono::DateTime<chrono::Utc>,
        limit: u32,
        apply: bool,
    ) -> Result<Vec<String>, StorageError> {
        wasm_gc::collect(self, tenant, before, limit, apply).await
    }

    async fn get_shared_wasm_module(
        &self,
        tenant: &str,
        digest: &orch8_types::plugin::WasmArtifactDigest,
        limit: u64,
    ) -> Result<Option<bytes::Bytes>, StorageError> {
        crate::artifacts::require_store(self.artifact_store.as_ref())?
            .get_wasm_module(tenant, digest, limit)
            .await
    }

    async fn delete_artifact(&self, key: &str) -> Result<(), StorageError> {
        crate::artifacts::require_store(self.artifact_store.as_ref())?
            .delete(key)
            .await
    }

    async fn list_artifacts(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<orch8_types::artifact::ArtifactMeta>, StorageError> {
        crate::artifacts::require_store(self.artifact_store.as_ref())?
            .list(&instance_id.to_string())
            .await
    }

    async fn list_artifact_gc_candidates(
        &self,
        cutoff: chrono::DateTime<chrono::Utc>,
        limit: u32,
    ) -> Result<Vec<InstanceId>, StorageError> {
        instances::list_artifact_gc_candidates(self, cutoff, limit).await
    }

    async fn mark_artifacts_gced(&self, instance_id: InstanceId) -> Result<(), StorageError> {
        instances::mark_artifacts_gced(self, instance_id).await
    }

    async fn list_instance_gc_candidates(
        &self,
        cutoff: chrono::DateTime<chrono::Utc>,
        limit: u32,
    ) -> Result<Vec<InstanceId>, StorageError> {
        instances::list_instance_gc_candidates(self, cutoff, limit).await
    }

    async fn purge_terminal_instances(&self, ids: &[InstanceId]) -> Result<u64, StorageError> {
        instances::purge_terminal_instances(self, ids).await
    }

    async fn delete_expired_auxiliary(
        &self,
        retention: &crate::AuxiliaryRetention,
        limit: u32,
    ) -> Result<u64, StorageError> {
        misc::delete_expired_auxiliary(self, retention, limit).await
    }

    async fn compact_storage(&self) -> Result<(), StorageError> {
        // Bounded: at most ~8 MiB (2000 default-size pages) per call, so a
        // big backlog of free pages is returned over several GC ticks.
        sqlx::query("PRAGMA incremental_vacuum(2000)")
            .execute(&self.pool)
            .await?;
        // Fold the WAL back into the main file and shrink it; a busy reader
        // just makes this a partial checkpoint (not an error).
        sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    // === Instance KV State ===

    async fn list_instance_kv_page(
        &self,
        instance: InstanceId,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<crate::restore::InstanceKvEntry>, StorageError> {
        kv_state::list_history_page(self, instance, after, limit).await
    }

    async fn set_instance_kv_expiring(
        &self,
        instance: InstanceId,
        key: &str,
        value: &serde_json::Value,
        expires_at: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        let mut conn = self.pool.acquire().await?;
        kv_state::write_instance_kv_on(&mut conn, instance, key, value, Some(expires_at)).await
    }

    async fn set_instance_kv(
        &self,
        instance_id: InstanceId,
        key: &str,
        value: &serde_json::Value,
    ) -> Result<(), StorageError> {
        self.set_instance_kv_impl(instance_id, key, value).await
    }

    async fn set_instance_kv_claimed(
        &self,
        instance_id: InstanceId,
        key: &str,
        value: &serde_json::Value,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        claimed_writes::cache(self, instance_id, key, value, claim_token).await
    }

    async fn get_instance_kv_claimed(
        &self,
        instance_id: InstanceId,
        tenant: &TenantId,
        key: &str,
        claim_token: DateTime<Utc>,
    ) -> Result<crate::ClaimedRead<Option<serde_json::Value>>, StorageError> {
        self.get_instance_kv_claimed_impl(instance_id, tenant, key, claim_token)
            .await
    }

    async fn get_instance_kv(
        &self,
        instance_id: InstanceId,
        key: &str,
    ) -> Result<Option<serde_json::Value>, StorageError> {
        self.get_instance_kv_impl(instance_id, key).await
    }

    async fn get_all_instance_kv(
        &self,
        instance_id: InstanceId,
    ) -> Result<std::collections::HashMap<String, serde_json::Value>, StorageError> {
        self.get_all_instance_kv_impl(instance_id).await
    }

    async fn delete_instance_kv_claimed(
        &self,
        instance_id: InstanceId,
        key: &str,
        claim_token: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, StorageError> {
        claimed_writes::delete_kv(self, instance_id, key, claim_token).await
    }

    async fn delete_instance_kv(
        &self,
        instance_id: InstanceId,
        key: &str,
    ) -> Result<(), StorageError> {
        self.delete_instance_kv_impl(instance_id, key).await
    }

    async fn delete_instance_kv_batch(
        &self,
        instance_id: InstanceId,
        keys: &[String],
    ) -> Result<(), StorageError> {
        self.delete_instance_kv_batch_impl(instance_id, keys).await
    }

    async fn set_shared_knowledge(
        &self,
        tenant_id: &str,
        namespace: &str,
        key: &str,
        value: &serde_json::Value,
    ) -> Result<(), StorageError> {
        self.set_shared_knowledge_impl(tenant_id, namespace, key, value)
            .await
    }

    async fn list_shared_knowledge(
        &self,
        tenant_id: &str,
        namespace: &str,
        limit: u32,
    ) -> Result<std::collections::HashMap<String, serde_json::Value>, StorageError> {
        self.list_shared_knowledge_impl(tenant_id, namespace, limit)
            .await
    }

    async fn get_shared_knowledge(
        &self,
        tenant_id: &str,
        namespace: &str,
        key: &str,
    ) -> Result<Option<serde_json::Value>, StorageError> {
        self.get_shared_knowledge_impl(tenant_id, namespace, key)
            .await
    }

    async fn delete_shared_knowledge(
        &self,
        tenant_id: &str,
        namespace: &str,
        key: &str,
    ) -> Result<(), StorageError> {
        self.delete_shared_knowledge_impl(tenant_id, namespace, key)
            .await
    }

    async fn delete_shared_knowledge_batch(
        &self,
        tenant_id: &str,
        namespace: &str,
        keys: &[String],
    ) -> Result<(), StorageError> {
        self.delete_shared_knowledge_batch_impl(tenant_id, namespace, keys)
            .await
    }

    // === Externalized State ===

    async fn save_externalized_state(
        &self,
        instance_id: InstanceId,
        ref_key: &str,
        payload: &serde_json::Value,
    ) -> Result<(), StorageError> {
        externalized::save(self, instance_id, ref_key, payload).await
    }

    async fn save_externalized_state_claimed(
        &self,
        instance_id: InstanceId,
        ref_key: &str,
        payload: &serde_json::Value,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        claimed_writes::externalized(self, instance_id, ref_key, payload, claim_token).await
    }

    async fn batch_save_externalized_state(
        &self,
        instance_id: InstanceId,
        entries: &[(String, serde_json::Value)],
    ) -> Result<(), StorageError> {
        externalized::batch_save(self, instance_id, entries).await
    }

    async fn list_externalized_entries(
        &self,
        instance_id: InstanceId,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<crate::externalizing::ExternalizedEntry>, StorageError> {
        externalized_snapshot::list(self, instance_id, after, limit).await
    }
    async fn restore_externalized_entry(
        &self,
        entry: &crate::externalizing::ExternalizedEntry,
    ) -> Result<(), StorageError> {
        externalized_snapshot::restore(self, entry).await
    }
    async fn get_externalized_state(
        &self,
        instance_id: InstanceId,
        ref_key: &str,
    ) -> Result<Option<serde_json::Value>, StorageError> {
        externalized::get(self, instance_id, ref_key).await
    }

    async fn batch_get_externalized_state(
        &self,
        refs: &[(InstanceId, String)],
    ) -> Result<std::collections::HashMap<(InstanceId, String), serde_json::Value>, StorageError>
    {
        externalized::batch_get(self, refs).await
    }

    async fn delete_externalized_state(&self, ref_key: &str) -> Result<(), StorageError> {
        externalized::delete(self, ref_key).await
    }

    async fn delete_expired_externalized_state(&self, limit: u32) -> Result<u64, StorageError> {
        externalized::delete_expired(self, limit).await
    }

    // === Resource Pools ===

    async fn create_resource_pool(
        &self,
        pool: &orch8_types::pool::ResourcePool,
    ) -> Result<(), StorageError> {
        pools::create(self, pool).await
    }

    async fn get_resource_pool(
        &self,
        id: uuid::Uuid,
    ) -> Result<Option<orch8_types::pool::ResourcePool>, StorageError> {
        pools::get(self, id).await
    }

    async fn list_resource_pools(
        &self,
        tenant_id: &TenantId,
    ) -> Result<Vec<orch8_types::pool::ResourcePool>, StorageError> {
        pools::list(self, tenant_id).await
    }

    async fn update_pool_round_robin_index(
        &self,
        pool_id: uuid::Uuid,
        index: u32,
    ) -> Result<(), StorageError> {
        pools::update_round_robin(self, pool_id, index).await
    }

    async fn delete_resource_pool(&self, id: uuid::Uuid) -> Result<(), StorageError> {
        pools::delete(self, id).await
    }

    async fn add_pool_resource(
        &self,
        resource: &orch8_types::pool::PoolResource,
    ) -> Result<(), StorageError> {
        pools::add_resource(self, resource).await
    }

    async fn list_pool_resources(
        &self,
        pool_id: uuid::Uuid,
    ) -> Result<Vec<orch8_types::pool::PoolResource>, StorageError> {
        pools::list_resources(self, pool_id).await
    }

    async fn update_pool_resource(
        &self,
        resource: &orch8_types::pool::PoolResource,
    ) -> Result<(), StorageError> {
        pools::update_resource(self, resource).await
    }

    async fn delete_pool_resource(&self, id: uuid::Uuid) -> Result<(), StorageError> {
        pools::delete_resource(self, id).await
    }

    async fn increment_resource_usage(
        &self,
        resource_id: uuid::Uuid,
        today: chrono::NaiveDate,
    ) -> Result<(), StorageError> {
        pools::increment_usage(self, resource_id, today).await
    }

    // === Checkpoints ===

    async fn save_checkpoint(
        &self,
        checkpoint: &orch8_types::checkpoint::Checkpoint,
    ) -> Result<(), StorageError> {
        checkpoints::save(self, checkpoint).await
    }

    async fn save_checkpoint_at_epoch(
        &self,
        tenant: &TenantId,
        expected_epoch: u64,
        checkpoint: &orch8_types::checkpoint::Checkpoint,
    ) -> Result<bool, StorageError> {
        let mut transaction = helpers::begin_immediate(&self.pool).await?;
        if !checkpoints::owns_epoch_on(
            &mut transaction,
            tenant,
            checkpoint.instance_id,
            expected_epoch,
        )
        .await?
        {
            return Ok(false);
        }
        checkpoints::save_on(&mut transaction, checkpoint).await?;
        transaction.commit().await?;
        Ok(true)
    }

    async fn get_latest_checkpoint(
        &self,
        instance_id: InstanceId,
    ) -> Result<Option<orch8_types::checkpoint::Checkpoint>, StorageError> {
        checkpoints::get_latest(self, instance_id).await
    }

    async fn get_checkpoint(
        &self,
        instance_id: InstanceId,
        checkpoint_id: Uuid,
    ) -> Result<Option<orch8_types::checkpoint::Checkpoint>, StorageError> {
        checkpoints::get(self, instance_id, checkpoint_id).await
    }

    async fn list_checkpoints(
        &self,
        instance_id: InstanceId,
        limit: u32,
    ) -> Result<Vec<orch8_types::checkpoint::Checkpoint>, StorageError> {
        checkpoints::list(self, instance_id, limit).await
    }

    async fn list_checkpoint_page(
        &self,
        instance_id: InstanceId,
        after: Option<Uuid>,
        limit: u32,
    ) -> Result<Vec<orch8_types::checkpoint::Checkpoint>, StorageError> {
        checkpoints::page(self, instance_id, after, limit).await
    }

    async fn prune_checkpoints(
        &self,
        instance_id: InstanceId,
        keep: u32,
    ) -> Result<u64, StorageError> {
        checkpoints::prune(self, instance_id, keep).await
    }

    async fn prune_checkpoints_at_epoch(
        &self,
        tenant: &TenantId,
        instance_id: InstanceId,
        expected_epoch: u64,
        keep: u32,
    ) -> Result<Option<u64>, StorageError> {
        let mut transaction = helpers::begin_immediate(&self.pool).await?;
        if !checkpoints::owns_epoch_on(&mut transaction, tenant, instance_id, expected_epoch)
            .await?
        {
            return Ok(None);
        }
        let count = checkpoints::prune_on(&mut transaction, instance_id, keep).await?;
        transaction.commit().await?;
        Ok(Some(count))
    }
}

// ============================================================================
// Sub-trait 11: MobileSyncStore
// ============================================================================

#[async_trait]
impl crate::MobileSyncStore for SqliteStorage {
    async fn register_mobile_device(
        &self,
        device: &crate::MobileDevice,
    ) -> Result<(), StorageError> {
        mobile_sync::register_mobile_device(self, device).await
    }

    async fn get_mobile_device(
        &self,
        device_id: &str,
    ) -> Result<Option<crate::MobileDevice>, StorageError> {
        mobile_sync::get_mobile_device(self, device_id).await
    }

    async fn update_device_last_sync(&self, device_id: &str) -> Result<(), StorageError> {
        mobile_sync::update_device_last_sync(self, device_id).await
    }

    async fn list_mobile_devices(
        &self,
        tenant_id: Option<&str>,
        limit: u32,
    ) -> Result<Vec<crate::MobileDevice>, StorageError> {
        mobile_sync::list_mobile_devices(self, tenant_id, limit).await
    }

    async fn mark_stale_devices_inactive(
        &self,
        stale_threshold_secs: i64,
    ) -> Result<u64, StorageError> {
        mobile_sync::mark_stale_devices_inactive(self, stale_threshold_secs).await
    }

    async fn upsert_mobile_instance_status(
        &self,
        status: &crate::MobileInstanceStatus,
    ) -> Result<(), StorageError> {
        mobile_sync::upsert_mobile_instance_status(self, status).await
    }

    async fn upsert_mobile_instance_status_batch(
        &self,
        statuses: &[crate::MobileInstanceStatus],
    ) -> Result<(), StorageError> {
        mobile_sync::upsert_mobile_instance_status_batch(self, statuses).await
    }

    async fn insert_mobile_approvals_batch(
        &self,
        approvals: &[crate::MobileApprovalRequest],
    ) -> Result<u64, StorageError> {
        mobile_sync::insert_mobile_approvals_batch(self, approvals).await
    }

    async fn create_mobile_command_if_absent(
        &self,
        command: &crate::MobileCommand,
    ) -> Result<bool, StorageError> {
        mobile_sync::create_mobile_command_if_absent(self, command).await
    }

    async fn list_mobile_instance_status(
        &self,
        tenant_id: Option<&str>,
        device_id: Option<&str>,
        limit: u32,
    ) -> Result<Vec<crate::MobileInstanceStatus>, StorageError> {
        mobile_sync::list_mobile_instance_status(self, tenant_id, device_id, limit).await
    }

    async fn insert_mobile_approval(
        &self,
        approval: &crate::MobileApprovalRequest,
    ) -> Result<bool, StorageError> {
        mobile_sync::insert_mobile_approval(self, approval).await
    }

    async fn get_mobile_approval(
        &self,
        id: &str,
    ) -> Result<Option<crate::MobileApprovalRequest>, StorageError> {
        mobile_sync::get_mobile_approval(self, id).await
    }

    async fn resolve_mobile_approval(
        &self,
        id: &str,
        resolution: &str,
    ) -> Result<Option<crate::MobileApprovalRequest>, StorageError> {
        mobile_sync::resolve_mobile_approval(self, id, resolution).await
    }

    async fn list_mobile_approvals_page(
        &self,
        tenant_id: Option<&str>,
        state: Option<&str>,
        limit: u32,
        offset: u64,
    ) -> Result<Vec<crate::MobileApprovalRequest>, StorageError> {
        mobile_sync::list_mobile_approvals_page(self, tenant_id, state, limit, offset).await
    }

    async fn expire_mobile_approvals(&self) -> Result<u64, StorageError> {
        mobile_sync::expire_mobile_approvals(self).await
    }

    async fn create_mobile_command(
        &self,
        command: &crate::MobileCommand,
    ) -> Result<(), StorageError> {
        mobile_sync::create_mobile_command(self, command).await
    }

    async fn create_mobile_command_with_wake(
        &self,
        command: &crate::MobileCommand,
        tenant_id: &str,
        created_at: chrono::DateTime<chrono::Utc>,
    ) -> Result<uuid::Uuid, StorageError> {
        mobile_sync::create_mobile_command_with_wake(self, command, tenant_id, created_at).await
    }

    async fn fetch_pending_commands(
        &self,
        device_id: &str,
        limit: u32,
    ) -> Result<Vec<crate::MobileCommand>, StorageError> {
        mobile_sync::fetch_pending_commands(self, device_id, limit).await
    }

    async fn ack_mobile_commands(
        &self,
        device_id: &str,
        command_ids: &[String],
    ) -> Result<u64, StorageError> {
        mobile_sync::ack_mobile_commands(self, device_id, command_ids).await
    }

    async fn cleanup_acked_commands(&self, older_than_secs: i64) -> Result<u64, StorageError> {
        mobile_sync::cleanup_acked_commands(self, older_than_secs).await
    }

    async fn cleanup_expired_commands(&self, ttl_secs: i64) -> Result<u64, StorageError> {
        mobile_sync::cleanup_expired_commands(self, ttl_secs).await
    }
}

/// Finish before returning: dropping a transaction only queues its rollback.
async fn finish_transaction<T>(
    tx: sqlx::Transaction<'_, sqlx::Sqlite>,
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
mod tests {
    use super::*;
    use crate::{
        AdminStore, ExecutionTreeStore, InstanceStore, OutputStore, SequenceStore, SignalStore,
        TelemetryStore, WorkerStore,
    };
    use orch8_types::context::ExecutionContext;
    use orch8_types::instance::{InstanceState, Priority, TaskInstance};
    use orch8_types::sequence::{BlockDefinition, SequenceStatus, StepDef};

    #[tokio::test]
    async fn mobile_pool_bounds_idle_connection_retention() {
        let storage = SqliteStorage::file_mobile(":memory:").await.unwrap();
        let options = storage.pool.options();

        assert_eq!(options.get_min_connections(), 0);
        assert_eq!(options.get_max_connections(), 5);
        assert_eq!(options.get_idle_timeout(), Some(Duration::from_secs(30)));
    }

    /// Simulates an on-device DB created by an older binary: a `task_instances`
    /// table missing a column that a later schema added. `reconcile_columns`
    /// must add it back rather than leaving reads/writes to fail.
    #[tokio::test]
    async fn reconcile_adds_missing_columns_from_old_db() {
        let opts = SqliteConnectOptions::from_str("sqlite::memory:")
            .unwrap()
            .create_if_missing(true)
            .foreign_keys(true);
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(opts)
            .await
            .unwrap();

        // "Old" schema: a task_instances from an earlier binary — it has all
        // the foundational NOT NULL columns but is missing several later-added
        // nullable columns (budget, session_id, concurrency_key, …). This is
        // the real forward-migration case; reconcile must add the nullable ones.
        sqlx::query(
            "CREATE TABLE task_instances (
                id TEXT PRIMARY KEY,
                sequence_id TEXT NOT NULL,
                tenant_id TEXT NOT NULL,
                namespace TEXT NOT NULL,
                state TEXT NOT NULL DEFAULT 'scheduled',
                next_fire_at TEXT,
                priority INTEGER NOT NULL DEFAULT 1,
                timezone TEXT NOT NULL DEFAULT 'UTC',
                metadata TEXT NOT NULL DEFAULT '{}',
                context TEXT NOT NULL DEFAULT '{}',
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "CREATE TABLE worker_tasks (
                id TEXT PRIMARY KEY,
                instance_id TEXT NOT NULL,
                block_id TEXT NOT NULL,
                handler_name TEXT NOT NULL,
                params TEXT NOT NULL DEFAULT '{}',
                context TEXT NOT NULL DEFAULT '{}',
                state TEXT NOT NULL DEFAULT 'pending',
                worker_id TEXT,
                queue_name TEXT,
                output TEXT,
                error_message TEXT,
                error_retryable INTEGER,
                attempt INTEGER NOT NULL DEFAULT 0,
                timeout_ms INTEGER,
                claimed_at TEXT,
                heartbeat_at TEXT,
                claim_epoch INTEGER NOT NULL DEFAULT 0,
                resume_checkpoint TEXT,
                checkpoint_seq INTEGER NOT NULL DEFAULT 0,
                completed_at TEXT,
                created_at TEXT NOT NULL,
                UNIQUE(instance_id, block_id)
            )",
        )
        .execute(&pool)
        .await
        .unwrap();

        let storage = SqliteStorage {
            recovery_owner: std::sync::Arc::new(std::sync::Mutex::new(None)),
            closing: std::sync::Mutex::new(None),
            memory_database: None,
            pool,
            artifact_store: None,
            execution_tree_clock: orch8_types::clock::SharedClock::default(),
        };

        // create_tables: CREATE IF NOT EXISTS is a no-op on the existing table,
        // so only the reconcile can recover the missing columns.
        storage.create_tables().await.unwrap();

        let cols = column_defs(&storage.pool, "task_instances").await.unwrap();
        let names: Vec<&str> = cols.iter().map(|c| c.name.as_str()).collect();
        for added in [
            "budget",
            "session_id",
            "concurrency_key",
            "max_concurrency",
            "idempotency_key",
            "parent_instance_id",
        ] {
            assert!(
                names.contains(&added),
                "reconcile should have added the missing `{added}` column, got {names:?}"
            );
        }
        let worker_columns = column_defs(&storage.pool, "worker_tasks").await.unwrap();
        assert!(
            worker_columns
                .iter()
                .any(|column| column.name == "requirements"),
            "reconcile should add durable worker requirements to an old database"
        );
    }

    #[tokio::test]
    async fn usage_events_record_and_aggregate() {
        use chrono::{Duration, Utc};
        let storage = SqliteStorage::in_memory().await.unwrap();
        let mk = |tenant: &str, model: &str, inp: i64, out: i64| crate::UsageEvent {
            tenant_id: tenant.into(),
            instance_id: None,
            block_id: Some("b".into()),
            kind: "llm_tokens".into(),
            model: model.into(),
            input_tokens: inp,
            output_tokens: out,
            created_at: Utc::now(),
        };
        storage
            .record_usage_event(&mk("t1", "gpt-4o", 100, 50))
            .await
            .unwrap();
        storage
            .record_usage_event(&mk("t1", "gpt-4o", 30, 20))
            .await
            .unwrap();
        storage
            .record_usage_event(&mk("t1", "claude", 10, 5))
            .await
            .unwrap();
        // Different tenant — must be excluded from t1's aggregation.
        storage
            .record_usage_event(&mk("t2", "gpt-4o", 999, 999))
            .await
            .unwrap();

        let agg = storage
            .query_usage(
                "t1",
                Utc::now() - Duration::hours(1),
                Utc::now() + Duration::hours(1),
            )
            .await
            .unwrap();
        assert_eq!(agg.len(), 2, "grouped by (kind, model)");
        let gpt = agg.iter().find(|a| a.model == "gpt-4o").unwrap();
        assert_eq!(
            (gpt.events, gpt.input_tokens, gpt.output_tokens),
            (2, 130, 70)
        );
        let claude = agg.iter().find(|a| a.model == "claude").unwrap();
        assert_eq!(
            (claude.events, claude.input_tokens, claude.output_tokens),
            (1, 10, 5)
        );
        assert!(agg.iter().all(|a| a.input_tokens < 999), "t2 excluded");

        // Window outside the events → empty.
        let future = Utc::now() + Duration::days(2);
        assert!(
            storage
                .query_usage("t1", future, future + Duration::hours(1))
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn usage_events_reject_negative_counts_before_insertion() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let mut event = crate::UsageEvent {
            tenant_id: "tenant".into(),
            instance_id: None,
            block_id: None,
            kind: "llm_tokens".into(),
            model: "model".into(),
            input_tokens: 0,
            output_tokens: 0,
            created_at: Utc::now(),
        };
        for (input, output) in [(-1, 0), (0, -1), (-1, -1)] {
            event.input_tokens = input;
            event.output_tokens = output;
            assert!(matches!(
                storage.record_usage_event(&event).await,
                Err(StorageError::Constraint(_))
            ));
        }
        assert!(
            storage
                .query_usage(
                    "tenant",
                    event.created_at - chrono::Duration::seconds(1),
                    event.created_at + chrono::Duration::seconds(1)
                )
                .await
                .unwrap()
                .is_empty()
        );

        event.input_tokens = 0;
        event.output_tokens = 0;
        storage.record_usage_event(&event).await.unwrap();
        let totals = storage
            .query_usage(
                "tenant",
                event.created_at - chrono::Duration::seconds(1),
                event.created_at + chrono::Duration::seconds(1),
            )
            .await
            .unwrap();
        assert_eq!(totals.len(), 1);
        assert_eq!((totals[0].input_tokens, totals[0].output_tokens), (0, 0));
    }

    #[tokio::test]
    async fn usage_window_orders_mixed_rfc3339_precisions_at_boundaries() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let timestamp = |value: &str| {
            chrono::DateTime::parse_from_rfc3339(value)
                .unwrap()
                .with_timezone(&Utc)
        };
        let instants = [
            ("whole", "2026-09-23T10:00:00Z"),
            ("before", "2026-09-23T10:00:00.099999Z"),
            ("start", "2026-09-23T10:00:00.100Z"),
            ("inside", "2026-09-23T10:00:00.100001Z"),
            ("last", "2026-09-23T10:00:00.199999Z"),
            ("end", "2026-09-23T10:00:00.200Z"),
            ("next", "2026-09-23T10:00:01Z"),
        ];
        for (model, at) in instants {
            storage
                .record_usage_event(&crate::UsageEvent {
                    tenant_id: "precision".into(),
                    instance_id: None,
                    block_id: None,
                    kind: "llm_tokens".into(),
                    model: model.into(),
                    input_tokens: 1,
                    output_tokens: 0,
                    created_at: timestamp(at),
                })
                .await
                .unwrap();
        }
        let models = |usage: Vec<crate::UsageAggregate>| {
            usage.into_iter().map(|row| row.model).collect::<Vec<_>>()
        };
        let middle = storage
            .query_usage(
                "precision",
                timestamp("2026-09-23T10:00:00.100Z"),
                timestamp("2026-09-23T10:00:00.200Z"),
            )
            .await
            .unwrap();
        assert_eq!(models(middle), ["inside", "last", "start"]);

        let first = storage
            .query_usage(
                "precision",
                timestamp("2026-09-23T10:00:00Z"),
                timestamp("2026-09-23T10:00:00.100Z"),
            )
            .await
            .unwrap();
        assert_eq!(models(first), ["before", "whole"]);

        let after_start = timestamp("2026-09-23T10:00:00.100000001Z");
        let late = storage
            .query_usage(
                "precision",
                after_start,
                timestamp("2026-09-23T10:00:00.200Z"),
            )
            .await
            .unwrap();
        assert_eq!(models(late), ["inside", "last"]);
        let early = storage
            .query_usage("precision", timestamp("2026-09-23T10:00:00Z"), after_start)
            .await
            .unwrap();
        assert_eq!(models(early), ["before", "start", "whole"]);
    }

    #[tokio::test]
    async fn sqlite_roundtrip_sequence() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let now = Utc::now();
        let seq = orch8_types::sequence::SequenceDefinition {
            embed: None,
            sub_tenant: None,
            schema: None,
            schema_version: orch8_types::sequence::SEQUENCE_SCHEMA_VERSION,
            id: SequenceId::new(),
            tenant_id: TenantId::unchecked("t1"),
            namespace: Namespace::new("default"),
            name: "test_seq".into(),
            version: 1,
            deprecated: false,
            status: SequenceStatus::default(),
            blocks: vec![BlockDefinition::Step(Box::new(StepDef {
                id: BlockId::new("s1"),
                handler: "noop".into(),
                params: serde_json::Value::Null,
                delay: None,
                retry: None,
                timeout: None,
                rate_limit_key: None,
                rate_budget: None,
                placement: None,
                send_window: None,
                context_access: None,
                cancellable: true,
                wait_for_input: None,
                queue_name: None,
                deadline: None,
                on_deadline_breach: None,
                fallback_handler: None,
                cache_key: None,
                output_schema: None,
                when: None,
                compensation: None,
            }))],
            interceptors: None,
            input_schema: None,
            sla: None,
            on_failure: None,
            on_cancel: None,
            placement: None,
            created_at: now,
        };
        storage.create_sequence(&seq).await.unwrap();
        let fetched = storage.get_sequence(seq.id).await.unwrap().unwrap();
        assert_eq!(fetched.name, "test_seq");
        assert_eq!(fetched.blocks.len(), 1);
    }

    #[tokio::test]
    async fn sqlite_roundtrip_instance() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let now = Utc::now();
        let inst = TaskInstance {
            claimed_at: None,
            sub_tenant: None,
            id: InstanceId::new(),
            sequence_id: SequenceId::new(),
            tenant_id: TenantId::unchecked("t1"),
            namespace: Namespace::new("default"),
            state: InstanceState::Scheduled,
            next_fire_at: Some(now),
            priority: Priority::High,
            timezone: "UTC".into(),
            metadata: serde_json::json!({"key": "val"}),
            context: ExecutionContext::default(),
            concurrency_key: None,
            max_concurrency: None,
            idempotency_key: None,
            session_id: None,
            parent_instance_id: None,
            budget: None,
            created_at: now,
            updated_at: now,
        };
        storage.create_instance(&inst).await.unwrap();
        let fetched = storage.get_instance(inst.id).await.unwrap().unwrap();
        assert_eq!(fetched.tenant_id.as_str(), "t1");
        assert_eq!(fetched.priority, Priority::High);
    }

    #[tokio::test]
    async fn sqlite_max_concurrency_roundtrips_full_u32_and_rejects_invalid_storage() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let now = Utc::now();
        let mut inst = TaskInstance {
            claimed_at: None,
            sub_tenant: None,
            id: InstanceId::new(),
            sequence_id: SequenceId::new(),
            tenant_id: TenantId::unchecked("max-concurrency-test"),
            namespace: Namespace::new("default"),
            state: InstanceState::Scheduled,
            next_fire_at: Some(now),
            priority: Priority::Normal,
            timezone: "UTC".into(),
            metadata: serde_json::json!({}),
            context: ExecutionContext::default(),
            concurrency_key: Some("key".into()),
            max_concurrency: Some(u32::MAX),
            idempotency_key: None,
            session_id: None,
            parent_instance_id: None,
            budget: None,
            created_at: now,
            updated_at: now,
        };
        storage.create_instance(&inst).await.unwrap();
        assert_eq!(
            storage
                .get_instance(inst.id)
                .await
                .unwrap()
                .unwrap()
                .max_concurrency,
            Some(u32::MAX)
        );

        let second = InstanceId::new();
        inst.id = second;
        storage.create_instances_batch(&[inst]).await.unwrap();
        assert_eq!(
            storage
                .get_instance(second)
                .await
                .unwrap()
                .unwrap()
                .max_concurrency,
            Some(u32::MAX)
        );

        sqlx::query("UPDATE task_instances SET max_concurrency = -1 WHERE id = ?")
            .bind(second.into_uuid().to_string())
            .execute(storage.pool())
            .await
            .unwrap();
        assert!(
            matches!(storage.get_instance(second).await, Err(StorageError::Query(message)) if message.contains("max_concurrency"))
        );
    }

    #[tokio::test]
    async fn sqlite_claim_due_instances() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let now = Utc::now();
        let inst = TaskInstance {
            claimed_at: None,
            sub_tenant: None,
            id: InstanceId::new(),
            sequence_id: SequenceId::new(),
            tenant_id: TenantId::unchecked("t1"),
            namespace: Namespace::new("default"),
            state: InstanceState::Scheduled,
            next_fire_at: Some(now - chrono::Duration::seconds(10)),
            priority: Priority::Normal,
            timezone: "UTC".into(),
            metadata: serde_json::json!({}),
            context: ExecutionContext::default(),
            concurrency_key: None,
            max_concurrency: None,
            idempotency_key: None,
            session_id: None,
            parent_instance_id: None,
            budget: None,
            created_at: now,
            updated_at: now,
        };
        storage.create_instance(&inst).await.unwrap();
        let claimed = storage.claim_due_instances(now, 10, 0).await.unwrap();
        assert_eq!(claimed.len(), 1);
        // Should not be claimed again.
        let claimed2 = storage.claim_due_instances(now, 10, 0).await.unwrap();
        assert_eq!(claimed2.len(), 0);
    }

    #[tokio::test]
    async fn detects_only_due_higher_priority_work() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let now = Utc::now();
        let mut inst = TaskInstance {
            claimed_at: None,
            sub_tenant: None,
            id: InstanceId::new(),
            sequence_id: SequenceId::new(),
            tenant_id: TenantId::unchecked("t1"),
            namespace: Namespace::new("default"),
            state: InstanceState::Scheduled,
            next_fire_at: Some(now),
            priority: Priority::High,
            timezone: "UTC".into(),
            metadata: serde_json::json!({}),
            context: ExecutionContext::default(),
            concurrency_key: None,
            max_concurrency: None,
            idempotency_key: None,
            session_id: None,
            parent_instance_id: None,
            budget: None,
            created_at: now,
            updated_at: now,
        };
        storage.create_instance(&inst).await.unwrap();
        assert!(
            storage
                .has_due_higher_priority(now, Priority::Normal)
                .await
                .unwrap()
        );
        assert!(
            !storage
                .has_due_higher_priority(now, Priority::High)
                .await
                .unwrap()
        );

        inst.id = InstanceId::new();
        inst.priority = Priority::Critical;
        inst.next_fire_at = Some(now + chrono::Duration::minutes(1));
        storage.create_instance(&inst).await.unwrap();
        assert!(
            !storage
                .has_due_higher_priority(now, Priority::High)
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn sqlite_ping() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        storage.ping().await.unwrap();
    }

    #[tokio::test]
    async fn record_or_get_emit_dedupe_first_call_inserts() {
        use crate::{DedupeScope, EmitDedupeOutcome};
        let storage = SqliteStorage::in_memory().await.unwrap();
        let parent = InstanceId::new();
        let candidate = InstanceId::new();

        let outcome = storage
            .record_or_get_emit_dedupe(&DedupeScope::Parent(parent), "k1", candidate)
            .await
            .unwrap();

        assert_eq!(outcome, EmitDedupeOutcome::Inserted);
    }

    #[tokio::test]
    async fn record_or_get_emit_dedupe_second_call_returns_existing() {
        use crate::{DedupeScope, EmitDedupeOutcome};
        let storage = SqliteStorage::in_memory().await.unwrap();
        let parent = InstanceId::new();
        let first = InstanceId::new();
        let second = InstanceId::new();

        let _ = storage
            .record_or_get_emit_dedupe(&DedupeScope::Parent(parent), "k", first)
            .await
            .unwrap();
        let outcome = storage
            .record_or_get_emit_dedupe(&DedupeScope::Parent(parent), "k", second)
            .await
            .unwrap();

        assert_eq!(outcome, EmitDedupeOutcome::AlreadyExists(first));
    }

    #[tokio::test]
    async fn record_or_get_emit_dedupe_per_parent_isolation() {
        use crate::{DedupeScope, EmitDedupeOutcome};
        let storage = SqliteStorage::in_memory().await.unwrap();
        let p1 = InstanceId::new();
        let p2 = InstanceId::new();
        let c1 = InstanceId::new();
        let c2 = InstanceId::new();

        let o1 = storage
            .record_or_get_emit_dedupe(&DedupeScope::Parent(p1), "k", c1)
            .await
            .unwrap();
        let o2 = storage
            .record_or_get_emit_dedupe(&DedupeScope::Parent(p2), "k", c2)
            .await
            .unwrap();

        assert_eq!(o1, EmitDedupeOutcome::Inserted);
        assert_eq!(o2, EmitDedupeOutcome::Inserted);
    }

    #[tokio::test]
    async fn record_or_get_emit_dedupe_concurrent_one_winner() {
        use crate::{DedupeScope, EmitDedupeOutcome};
        let storage = std::sync::Arc::new(SqliteStorage::in_memory().await.unwrap());
        let parent = InstanceId::new();

        let candidates: Vec<_> = (0..10).map(|_| InstanceId::new()).collect();
        let mut handles = Vec::new();
        for cand in candidates.iter().copied() {
            let s = storage.clone();
            handles.push(tokio::spawn(async move {
                s.record_or_get_emit_dedupe(&DedupeScope::Parent(parent), "race", cand)
                    .await
                    .unwrap()
            }));
        }

        let mut inserted = 0;
        let mut existing_ids = std::collections::HashSet::new();
        for h in handles {
            match h.await.unwrap() {
                EmitDedupeOutcome::Inserted => inserted += 1,
                EmitDedupeOutcome::AlreadyExists(id) => {
                    existing_ids.insert(id);
                }
            }
        }
        assert_eq!(inserted, 1, "exactly one task should win the race");
        assert_eq!(
            existing_ids.len(),
            1,
            "all losers should observe the same winner id"
        );
    }

    /// T15: TTL sweep deletes dedupe rows older than the cutoff and leaves
    /// recent rows in place. We backdate one row via a direct UPDATE since
    /// `created_at` is set by the default clause on insert.
    #[tokio::test]
    async fn delete_expired_emit_event_dedupe_removes_old_rows() {
        use crate::{DedupeScope, EmitDedupeOutcome};

        let storage = SqliteStorage::in_memory().await.unwrap();
        let parent = InstanceId::new();
        let old_child = InstanceId::new();
        let fresh_child = InstanceId::new();

        // Insert two dedupe rows with different keys under the same parent.
        storage
            .record_or_get_emit_dedupe(&DedupeScope::Parent(parent), "old", old_child)
            .await
            .unwrap();
        storage
            .record_or_get_emit_dedupe(&DedupeScope::Parent(parent), "fresh", fresh_child)
            .await
            .unwrap();

        // Backdate the "old" row to 40 days ago (past the 30d TTL).
        let backdated = (chrono::Utc::now() - chrono::Duration::days(40)).to_rfc3339();
        sqlx::query(
            "UPDATE emit_event_dedupe SET created_at = ?1
             WHERE scope_kind = 'parent' AND scope_value = ?2 AND dedupe_key = ?3",
        )
        .bind(&backdated)
        .bind(parent.to_string())
        .bind("old")
        .execute(&storage.pool)
        .await
        .unwrap();

        // Sweep with cutoff = now - 30d.
        let cutoff = chrono::Utc::now() - chrono::Duration::days(30);
        let deleted = storage
            .delete_expired_emit_event_dedupe(cutoff, 100)
            .await
            .unwrap();
        assert_eq!(deleted, 1, "only the backdated row should be swept");

        // Fresh row still resolves (second call -> AlreadyExists), old row was
        // removed (second call -> Inserted, since the row is gone).
        let fresh_outcome = storage
            .record_or_get_emit_dedupe(&DedupeScope::Parent(parent), "fresh", InstanceId::new())
            .await
            .unwrap();
        assert_eq!(fresh_outcome, EmitDedupeOutcome::AlreadyExists(fresh_child));

        let old_outcome = storage
            .record_or_get_emit_dedupe(&DedupeScope::Parent(parent), "old", InstanceId::new())
            .await
            .unwrap();
        assert_eq!(
            old_outcome,
            EmitDedupeOutcome::Inserted,
            "old row should be gone, letting a fresh insert succeed"
        );
    }

    /// Idempotent sweep -- a second pass with an unchanged cutoff finds
    /// nothing to delete. Guards against an accidental infinite-delete loop.
    #[tokio::test]
    async fn delete_expired_emit_event_dedupe_on_empty_store_is_zero() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let cutoff = chrono::Utc::now();
        let deleted = storage
            .delete_expired_emit_event_dedupe(cutoff, 100)
            .await
            .unwrap();
        assert_eq!(deleted, 0);
    }

    // === R4 / finding #2: atomic dedupe + instance creation =================

    fn mk_inst_for_dedupe(id: InstanceId) -> TaskInstance {
        let now = Utc::now();
        TaskInstance {
            claimed_at: None,
            sub_tenant: None,
            id,
            sequence_id: SequenceId::new(),
            tenant_id: TenantId::unchecked("t1"),
            namespace: Namespace::new("default"),
            state: InstanceState::Scheduled,
            next_fire_at: Some(now),
            priority: Priority::Normal,
            timezone: String::new(),
            metadata: serde_json::json!({}),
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

    #[tokio::test]
    async fn create_instance_with_dedupe_first_call_persists_instance() {
        use crate::{DedupeScope, EmitDedupeOutcome};
        let storage = SqliteStorage::in_memory().await.unwrap();
        let parent = InstanceId::new();
        let child_id = InstanceId::new();
        let inst = mk_inst_for_dedupe(child_id);

        let outcome = storage
            .create_instance_with_dedupe(&DedupeScope::Parent(parent), "k1", &inst)
            .await
            .unwrap();

        assert_eq!(outcome, EmitDedupeOutcome::Inserted);
        // Storage invariant: Inserted implies the child instance is present.
        let fetched = storage.get_instance(child_id).await.unwrap();
        assert!(
            fetched.is_some(),
            "Inserted outcome must leave the child instance persisted"
        );
    }

    #[tokio::test]
    async fn create_instance_with_dedupe_second_call_skips_instance_insert() {
        use crate::{DedupeScope, EmitDedupeOutcome};
        let storage = SqliteStorage::in_memory().await.unwrap();
        let parent = InstanceId::new();
        let first_id = InstanceId::new();
        let second_id = InstanceId::new();
        let inst1 = mk_inst_for_dedupe(first_id);
        let inst2 = mk_inst_for_dedupe(second_id);

        let o1 = storage
            .create_instance_with_dedupe(&DedupeScope::Parent(parent), "k", &inst1)
            .await
            .unwrap();
        let o2 = storage
            .create_instance_with_dedupe(&DedupeScope::Parent(parent), "k", &inst2)
            .await
            .unwrap();

        assert_eq!(o1, EmitDedupeOutcome::Inserted);
        assert_eq!(o2, EmitDedupeOutcome::AlreadyExists(first_id));

        // First instance persisted, second NOT inserted (dedupe rejected it).
        assert!(storage.get_instance(first_id).await.unwrap().is_some());
        assert!(
            storage.get_instance(second_id).await.unwrap().is_none(),
            "AlreadyExists must NOT create the candidate instance"
        );
    }

    #[tokio::test]
    async fn create_instance_with_dedupe_different_parents_both_insert() {
        use crate::{DedupeScope, EmitDedupeOutcome};
        let storage = SqliteStorage::in_memory().await.unwrap();
        let p1 = InstanceId::new();
        let p2 = InstanceId::new();
        let c1_id = InstanceId::new();
        let c2_id = InstanceId::new();

        let o1 = storage
            .create_instance_with_dedupe(&DedupeScope::Parent(p1), "k", &mk_inst_for_dedupe(c1_id))
            .await
            .unwrap();
        let o2 = storage
            .create_instance_with_dedupe(&DedupeScope::Parent(p2), "k", &mk_inst_for_dedupe(c2_id))
            .await
            .unwrap();

        assert_eq!(o1, EmitDedupeOutcome::Inserted);
        assert_eq!(o2, EmitDedupeOutcome::Inserted);
        assert!(storage.get_instance(c1_id).await.unwrap().is_some());
        assert!(storage.get_instance(c2_id).await.unwrap().is_some());
        assert_ne!(c1_id, c2_id);
    }

    // === R7: tenant-scope dedupe ===========================================

    /// Two different parents in the SAME tenant, same dedupe key under
    /// tenant scope -> second call is deduped to the first child. Proves
    /// tenant-wide at-most-once fan-out works.
    #[tokio::test]
    async fn create_instance_with_dedupe_tenant_scope_dedupes_across_parents() {
        use crate::{DedupeScope, EmitDedupeOutcome};
        let storage = SqliteStorage::in_memory().await.unwrap();
        let tenant = TenantId::unchecked("acme");
        let first_id = InstanceId::new();
        let second_id = InstanceId::new();
        let mut inst1 = mk_inst_for_dedupe(first_id);
        inst1.tenant_id = tenant.clone();
        let mut inst2 = mk_inst_for_dedupe(second_id);
        inst2.tenant_id = tenant.clone();

        let o1 = storage
            .create_instance_with_dedupe(&DedupeScope::Tenant(tenant.clone()), "welcome", &inst1)
            .await
            .unwrap();
        let o2 = storage
            .create_instance_with_dedupe(&DedupeScope::Tenant(tenant.clone()), "welcome", &inst2)
            .await
            .unwrap();

        assert_eq!(o1, EmitDedupeOutcome::Inserted);
        assert_eq!(
            o2,
            EmitDedupeOutcome::AlreadyExists(first_id),
            "second tenant-scope call must dedupe to the first child"
        );
        assert!(storage.get_instance(first_id).await.unwrap().is_some());
        assert!(
            storage.get_instance(second_id).await.unwrap().is_none(),
            "tenant-scope AlreadyExists must NOT persist the second candidate"
        );
    }

    /// Same dedupe key under tenant scope in TWO DIFFERENT tenants -> both
    /// succeed independently. Proves tenant isolation.
    #[tokio::test]
    async fn create_instance_with_dedupe_tenant_scope_isolates_tenants() {
        use crate::{DedupeScope, EmitDedupeOutcome};
        let storage = SqliteStorage::in_memory().await.unwrap();
        let t1 = TenantId::unchecked("acme");
        let t2 = TenantId::unchecked("globex");
        let c1 = InstanceId::new();
        let c2 = InstanceId::new();
        let mut i1 = mk_inst_for_dedupe(c1);
        i1.tenant_id = t1.clone();
        let mut i2 = mk_inst_for_dedupe(c2);
        i2.tenant_id = t2.clone();

        let o1 = storage
            .create_instance_with_dedupe(&DedupeScope::Tenant(t1), "k", &i1)
            .await
            .unwrap();
        let o2 = storage
            .create_instance_with_dedupe(&DedupeScope::Tenant(t2), "k", &i2)
            .await
            .unwrap();

        assert_eq!(o1, EmitDedupeOutcome::Inserted);
        assert_eq!(o2, EmitDedupeOutcome::Inserted);
        assert_ne!(c1, c2);
    }

    /// Parent scope and tenant scope share the same dedupe_key but land in
    /// independent namespaces (scope_kind is part of the PK), so both insert.
    #[tokio::test]
    async fn create_instance_with_dedupe_parent_and_tenant_scopes_are_independent() {
        use crate::{DedupeScope, EmitDedupeOutcome};
        let storage = SqliteStorage::in_memory().await.unwrap();
        let parent = InstanceId::new();
        let tenant = TenantId::unchecked("acme");
        let cp = InstanceId::new();
        let ct = InstanceId::new();
        let mut ip = mk_inst_for_dedupe(cp);
        ip.tenant_id = tenant.clone();
        let mut it = mk_inst_for_dedupe(ct);
        it.tenant_id = tenant.clone();

        let op = storage
            .create_instance_with_dedupe(&DedupeScope::Parent(parent), "k", &ip)
            .await
            .unwrap();
        let ot = storage
            .create_instance_with_dedupe(&DedupeScope::Tenant(tenant), "k", &it)
            .await
            .unwrap();

        assert_eq!(op, EmitDedupeOutcome::Inserted);
        assert_eq!(ot, EmitDedupeOutcome::Inserted);
        assert_ne!(cp, ct);
    }

    /// R4 atomicity guarantee: if the instance INSERT fails AFTER the dedupe
    /// row has been inserted inside the same transaction, the dedupe row must
    /// be rolled back too. Otherwise a crashed/failed create would leave a
    /// stale `(parent, key)` row pointing at a non-existent instance, and a
    /// subsequent retry would be wrongly deduped to a ghost id.
    ///
    /// We force the failure via a duplicate `task_instances.id` (PK conflict)
    /// -- independent of FK enforcement, which is off by default in SQLite.
    #[tokio::test]
    async fn create_instance_with_dedupe_rolls_back_dedupe_on_insert_failure() {
        use crate::{DedupeScope, EmitDedupeOutcome};
        let storage = SqliteStorage::in_memory().await.unwrap();
        let parent = InstanceId::new();
        let colliding_id = InstanceId::new();

        // Pre-seed a row with the same id so the second insert hits a PK
        // conflict, forcing the instance INSERT inside the dedupe tx to fail.
        let pre = mk_inst_for_dedupe(colliding_id);
        storage.create_instance(&pre).await.unwrap();

        // Build a distinct instance with the SAME id (collides on PK) but a
        // fresh sequence so there's no doubt about why the insert fails.
        let colliding = mk_inst_for_dedupe(colliding_id);

        let result = storage
            .create_instance_with_dedupe(&DedupeScope::Parent(parent), "k1", &colliding)
            .await;
        assert!(
            result.is_err(),
            "instance insert must fail on duplicate PK, but got {result:?}"
        );

        // Key claim: the dedupe row was rolled back with the failed insert.
        // A fresh candidate under the same (parent, key) must be accepted as
        // Inserted, not returned as AlreadyExists.
        let fresh_candidate = InstanceId::new();
        let retry = storage
            .record_or_get_emit_dedupe(&DedupeScope::Parent(parent), "k1", fresh_candidate)
            .await
            .unwrap();
        assert_eq!(
            retry,
            EmitDedupeOutcome::Inserted,
            "failed create_instance_with_dedupe must NOT leave a dedupe row \
             behind -- retry should see a fresh slot"
        );

        // And the instance that failed to insert must be absent. Only the
        // pre-seeded row with `colliding_id` exists, so the contract here is
        // simply: neither insert from the failing call survived as a new row.
        let still_pre = storage.get_instance(colliding_id).await.unwrap();
        assert!(
            still_pre.is_some(),
            "pre-seeded row must still be present (it was never part of the tx)"
        );
    }

    // === R5 / finding #4: atomic signal enqueue gated on non-terminal state =

    fn mk_signal_for(target: InstanceId) -> orch8_types::signal::Signal {
        orch8_types::signal::Signal {
            id: Uuid::now_v7(),
            instance_id: target,
            signal_type: orch8_types::signal::SignalType::Cancel,
            payload: serde_json::Value::Null,
            delivered: false,
            created_at: Utc::now(),
            delivered_at: None,
        }
    }

    #[tokio::test]
    async fn enqueue_signal_if_active_succeeds_when_target_running() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let target = mk_inst_for_dedupe(InstanceId::new());
        // mk_inst_for_dedupe seeds `Scheduled`; flip to Running so the
        // non-terminal branch is exercised explicitly.
        storage.create_instance(&target).await.unwrap();
        storage
            .update_instance_state(target.id, InstanceState::Running, None)
            .await
            .unwrap();

        let signal = mk_signal_for(target.id);
        storage.enqueue_signal_if_active(&signal).await.unwrap();

        let pending = storage.get_pending_signals(target.id).await.unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].id, signal.id);
    }

    /// Core R5 invariant: rejected calls must NOT leave a stale row in
    /// `signal_inbox`. This is the guarantee the atomic path was introduced to
    /// provide -- a permanent rejection must roll back cleanly.
    #[tokio::test]
    async fn enqueue_signal_if_active_rejects_terminal_and_leaves_no_row() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let target = mk_inst_for_dedupe(InstanceId::new());
        storage.create_instance(&target).await.unwrap();
        storage
            .update_instance_state(target.id, InstanceState::Running, None)
            .await
            .unwrap();
        storage
            .update_instance_state(target.id, InstanceState::Completed, None)
            .await
            .unwrap();

        let signal = mk_signal_for(target.id);
        let err = storage
            .enqueue_signal_if_active(&signal)
            .await
            .expect_err("expected TerminalTarget on terminal target");
        assert!(
            matches!(err, StorageError::TerminalTarget { .. }),
            "expected TerminalTarget, got: {err:?}"
        );

        let pending = storage.get_pending_signals(target.id).await.unwrap();
        assert!(
            pending.is_empty(),
            "rejected enqueue_signal_if_active must not persist a row, got: {pending:?}"
        );
    }

    #[tokio::test]
    async fn enqueue_signal_if_active_returns_not_found_for_missing_target() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let missing = InstanceId::new();
        let signal = mk_signal_for(missing);

        let err = storage
            .enqueue_signal_if_active(&signal)
            .await
            .expect_err("expected NotFound for missing target");
        assert!(
            matches!(
                err,
                StorageError::NotFound {
                    entity: "task_instance",
                    ..
                }
            ),
            "expected NotFound, got: {err:?}"
        );

        let pending = storage.get_pending_signals(missing).await.unwrap();
        assert!(pending.is_empty());
    }

    /// Fix-2 regression: a corrupted `state` column (unknown string) MUST NOT
    /// silently coerce to `Scheduled` and let the INSERT through. The strict
    /// parser used by `enqueue_if_active` surfaces this as `StorageError::Query`,
    /// matching Postgres's contract.
    #[tokio::test]
    async fn enqueue_signal_if_active_rejects_corrupted_state() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let target = mk_inst_for_dedupe(InstanceId::new());
        storage.create_instance(&target).await.unwrap();

        // Write a junk value directly into the state column. No public API
        // can produce this -- it models a legacy row, a migration bug, or a
        // corrupted file.
        sqlx::query("UPDATE task_instances SET state = ?1 WHERE id = ?2")
            .bind("totally_bogus_state")
            .bind(target.id.to_string())
            .execute(&storage.pool)
            .await
            .unwrap();

        let signal = mk_signal_for(target.id);
        let err = storage
            .enqueue_signal_if_active(&signal)
            .await
            .expect_err("expected Query error on corrupted state");
        match &err {
            StorageError::Query(msg) => assert!(
                msg.contains("unknown instance state"),
                "expected 'unknown instance state' in message, got: {msg}"
            ),
            other => panic!("expected StorageError::Query, got: {other:?}"),
        }

        // And crucially: no row leaked through.
        let pending = storage.get_pending_signals(target.id).await.unwrap();
        assert!(
            pending.is_empty(),
            "corrupted-state rejection must not persist a signal, got: {pending:?}"
        );
    }

    #[tokio::test]
    async fn fk_cascade_deletes_child_rows_when_instance_deleted() {
        use orch8_types::execution::{BlockType, ExecutionNode};
        use orch8_types::output::BlockOutput;
        use orch8_types::signal::{Signal, SignalType};
        use orch8_types::worker::{WorkerTask, WorkerTaskState};

        let storage = SqliteStorage::in_memory().await.unwrap();
        let now = Utc::now();

        let seq = orch8_types::sequence::SequenceDefinition {
            embed: None,
            sub_tenant: None,
            schema: None,
            schema_version: orch8_types::sequence::SEQUENCE_SCHEMA_VERSION,
            id: SequenceId::new(),
            tenant_id: TenantId::unchecked("t"),
            namespace: Namespace::new("ns"),
            name: "fk-test".into(),
            version: 1,
            deprecated: false,
            status: SequenceStatus::default(),
            blocks: vec![BlockDefinition::Step(Box::new(StepDef {
                id: BlockId::new("s1"),
                handler: "h".into(),
                params: serde_json::Value::Null,
                delay: None,
                retry: None,
                timeout: None,
                rate_limit_key: None,
                rate_budget: None,
                placement: None,
                send_window: None,
                context_access: None,
                cancellable: true,
                wait_for_input: None,
                queue_name: None,
                deadline: None,
                on_deadline_breach: None,
                fallback_handler: None,
                cache_key: None,
                output_schema: None,
                when: None,
                compensation: None,
            }))],
            interceptors: None,
            input_schema: None,
            sla: None,
            on_failure: None,
            on_cancel: None,
            placement: None,
            created_at: now,
        };
        storage.create_sequence(&seq).await.unwrap();

        let inst = TaskInstance {
            claimed_at: None,
            sub_tenant: None,
            id: InstanceId::new(),
            sequence_id: seq.id,
            tenant_id: TenantId::unchecked("t"),
            namespace: Namespace::new("ns"),
            state: InstanceState::Running,
            next_fire_at: None,
            priority: Priority::Normal,
            timezone: "UTC".into(),
            metadata: serde_json::json!({}),
            context: ExecutionContext::default(),
            concurrency_key: None,
            max_concurrency: None,
            idempotency_key: None,
            session_id: None,
            parent_instance_id: None,
            budget: None,
            created_at: now,
            updated_at: now,
        };
        storage.create_instance(&inst).await.unwrap();

        // Seed child rows
        storage
            .create_execution_node(&ExecutionNode {
                id: ExecutionNodeId::new(),
                instance_id: inst.id,
                block_id: BlockId::new("s1"),
                parent_id: None,
                block_type: BlockType::Step,
                branch_index: None,
                state: NodeState::Running,
                started_at: Some(now),
                completed_at: None,
            })
            .await
            .unwrap();

        storage
            .save_block_output(&BlockOutput {
                id: Uuid::now_v7(),
                instance_id: inst.id,
                block_id: BlockId::new("s1"),
                output: serde_json::json!({}),
                output_ref: None,
                output_size: 0,
                attempt: 1,
                created_at: now,
            })
            .await
            .unwrap();

        storage
            .enqueue_signal(&Signal {
                id: Uuid::now_v7(),
                instance_id: inst.id,
                signal_type: SignalType::Custom("sig".into()),
                payload: serde_json::json!({}),
                delivered: false,
                created_at: now,
                delivered_at: None,
            })
            .await
            .unwrap();

        let wt_id = Uuid::now_v7();
        storage
            .create_worker_task(&WorkerTask {
                id: wt_id,
                instance_id: inst.id,
                block_id: BlockId::new("s1"),
                handler_name: "h".into(),
                queue_name: None,
                requirements: orch8_types::continuity::CapsuleRequirements::default(),
                params: serde_json::json!({}),
                context: serde_json::json!({}),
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
                created_at: now,
                effect_id: None,
                continuity_epoch: None,
                heartbeat_timeout_secs: None,
                wait_for_callback: false,
                lease_secs: None,
                carries_credentials: false,
                claimed_runtime_kind: None,
            })
            .await
            .unwrap();

        // Verify child rows exist
        assert!(
            !storage
                .get_execution_tree(inst.id)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(storage.get_worker_task(wt_id).await.unwrap().is_some());

        // Delete instance via raw SQL (no trait method exists)
        sqlx::query("DELETE FROM task_instances WHERE id = ?1")
            .bind(inst.id.into_uuid().to_string())
            .execute(&storage.pool)
            .await
            .unwrap();

        // All child rows must be cascade-deleted
        assert!(
            storage
                .get_execution_tree(inst.id)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(storage.get_worker_task(wt_id).await.unwrap().is_none());
        assert!(
            storage
                .get_pending_signals(inst.id)
                .await
                .unwrap()
                .is_empty()
        );
    }

    // -- Rollback policy tests --

    #[tokio::test]
    async fn sqlite_rollback_policy_crud() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let tenant = "t1";
        let seq = "seq-a";

        // Create
        storage
            .create_rollback_policy(tenant, seq, 0.1, 300, None, None, None)
            .await
            .unwrap();

        // Read
        let policy = storage
            .get_rollback_policy(tenant, seq)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(policy.tenant_id, tenant);
        assert_eq!(policy.sequence_name, seq);
        assert!((policy.error_rate_threshold - 0.1).abs() < f64::EPSILON);
        assert_eq!(policy.time_window_secs, 300);
        assert!(policy.enabled);
        assert!(policy.webhook_url.is_none());

        // Update via create (upsert)
        storage
            .create_rollback_policy(
                tenant,
                seq,
                0.2,
                600,
                None,
                None,
                Some("https://hooks.example.com/rollback"),
            )
            .await
            .unwrap();
        let policy = storage
            .get_rollback_policy(tenant, seq)
            .await
            .unwrap()
            .unwrap();
        assert!((policy.error_rate_threshold - 0.2).abs() < f64::EPSILON);
        assert_eq!(policy.time_window_secs, 600);
        assert_eq!(
            policy.webhook_url.as_deref(),
            Some("https://hooks.example.com/rollback")
        );

        // List
        let policies = storage
            .list_rollback_policies(Some(tenant), 100)
            .await
            .unwrap();
        assert_eq!(policies.len(), 1);

        // List all tenants
        storage
            .create_rollback_policy("t2", seq, 0.05, 100, None, None, None)
            .await
            .unwrap();
        let all = storage.list_rollback_policies(None, 100).await.unwrap();
        assert_eq!(all.len(), 2);

        // Delete
        storage.delete_rollback_policy(tenant, seq).await.unwrap();
        assert!(
            storage
                .get_rollback_policy(tenant, seq)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn sqlite_rollback_history_recorded() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        storage
            .record_rollback("t1", "seq-x", 0.15, 0.1, "threshold_breach")
            .await
            .unwrap();

        let rows: Vec<(i64, String, String, f64, f64, String)> =
            sqlx::query_as("SELECT id, tenant_id, sequence_name, error_rate, threshold, reason FROM rollback_history")
                .fetch_all(&storage.pool)
                .await
                .unwrap();
        assert_eq!(rows.len(), 1);
        let (_, tenant, seq, rate, threshold, reason) = &rows[0];
        assert_eq!(tenant, "t1");
        assert_eq!(seq, "seq-x");
        assert!((rate - 0.15).abs() < f64::EPSILON);
        assert!((threshold - 0.1).abs() < f64::EPSILON);
        assert_eq!(reason, "threshold_breach");
    }

    #[tokio::test]
    async fn sqlite_query_error_rate_computes_from_telemetry() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let seq = "seq-y";

        // Insert 2 failed and 1 success event
        for _ in 0..2 {
            storage
                .ingest_telemetry_error(
                    "RuntimeError",
                    "boom",
                    None,
                    "d1",
                    "iOS",
                    "17",
                    "1.0",
                    "0.1",
                    "t1",
                    Some("i1"),
                    Some(seq),
                )
                .await
                .unwrap();
        }
        storage
            .ingest_telemetry_event(
                "InstanceCompleted",
                &serde_json::json!({"sequence_name": seq}).to_string(),
                "d1",
                "iOS",
                "17",
                "1.0",
                "0.1",
                "t1",
                chrono::Utc::now(),
            )
            .await
            .unwrap();

        let rate = storage.query_error_rate("t1", seq, 3600).await.unwrap();
        assert!(rate.is_some());
        // 2 failed out of 3 total where sequence_name matches
        // Wait - the success event also has sequence_name in payload,
        // so total = 3, failed = 2
        assert!((rate.unwrap() - 0.666_666).abs() < 0.001);
    }

    #[tokio::test]
    async fn sqlite_list_rollback_history_filtered() {
        let storage = SqliteStorage::in_memory().await.unwrap();

        storage
            .record_rollback("t1", "seq-a", 0.1, 0.05, "r1")
            .await
            .unwrap();
        storage
            .record_rollback("t1", "seq-b", 0.2, 0.1, "r2")
            .await
            .unwrap();
        storage
            .record_rollback("t2", "seq-a", 0.3, 0.15, "r3")
            .await
            .unwrap();

        // All
        let all = storage
            .list_rollback_history(None, None, 100)
            .await
            .unwrap();
        assert_eq!(all.len(), 3);

        // Filter by tenant
        let t1 = storage
            .list_rollback_history(Some("t1"), None, 100)
            .await
            .unwrap();
        assert_eq!(t1.len(), 2);

        // Filter by sequence
        let seq_a = storage
            .list_rollback_history(None, Some("seq-a"), 100)
            .await
            .unwrap();
        assert_eq!(seq_a.len(), 2);

        // Filter by both
        let both = storage
            .list_rollback_history(Some("t1"), Some("seq-a"), 100)
            .await
            .unwrap();
        assert_eq!(both.len(), 1);
        assert!((both[0].error_rate - 0.1).abs() < f64::EPSILON);

        // Limit
        let limited = storage.list_rollback_history(None, None, 2).await.unwrap();
        assert_eq!(limited.len(), 2);
    }

    #[tokio::test]
    async fn sqlite_query_error_rate_returns_none_when_no_events() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let rate = storage.query_error_rate("t1", "seq-z", 3600).await.unwrap();
        assert!(rate.is_none());
    }

    #[tokio::test]
    async fn sqlite_ingest_telemetry_event_enriches_payload_with_tenant_id() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let now = chrono::Utc::now();
        storage
            .ingest_telemetry_event(
                "InstanceCompleted",
                r#"{"sequence_name":"seq1"}"#,
                "dev1",
                "iOS",
                "17",
                "1.0",
                "0.4.0",
                "my-tenant",
                now,
            )
            .await
            .unwrap();

        let row: (String,) =
            sqlx::query_as("SELECT payload FROM telemetry_events ORDER BY id DESC LIMIT 1")
                .fetch_one(storage.pool())
                .await
                .unwrap();
        let payload: serde_json::Value = serde_json::from_str(&row.0).unwrap();
        assert_eq!(payload["tenant_id"], "my-tenant");
        assert_eq!(payload["sequence_name"], "seq1");
    }

    #[tokio::test]
    async fn sqlite_ingest_telemetry_event_preserves_existing_tenant_id() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let now = chrono::Utc::now();
        storage
            .ingest_telemetry_event(
                "InstanceCompleted",
                r#"{"sequence_name":"seq1","tenant_id":"original"}"#,
                "dev1",
                "iOS",
                "17",
                "1.0",
                "0.4.0",
                "overrider",
                now,
            )
            .await
            .unwrap();

        let row: (String,) =
            sqlx::query_as("SELECT payload FROM telemetry_events ORDER BY id DESC LIMIT 1")
                .fetch_one(storage.pool())
                .await
                .unwrap();
        let payload: serde_json::Value = serde_json::from_str(&row.0).unwrap();
        assert_eq!(payload["tenant_id"], "original");
    }

    #[tokio::test]
    async fn sqlite_ingest_error_includes_tenant_id() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        storage
            .ingest_telemetry_error(
                "RuntimeError",
                "step failed",
                None,
                "dev1",
                "iOS",
                "17",
                "1.0",
                "0.4.0",
                "t1",
                None,
                Some("seq-x"),
            )
            .await
            .unwrap();

        let row: (String,) =
            sqlx::query_as("SELECT payload FROM telemetry_events ORDER BY id DESC LIMIT 1")
                .fetch_one(storage.pool())
                .await
                .unwrap();
        let payload: serde_json::Value = serde_json::from_str(&row.0).unwrap();
        assert_eq!(payload["tenant_id"], "t1");
        assert_eq!(payload["sequence_name"], "seq-x");
    }

    #[tokio::test]
    async fn sqlite_query_error_rate_filters_by_tenant() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let now = chrono::Utc::now();

        // Tenant A: 1 success event
        storage
            .ingest_telemetry_event(
                "InstanceCompleted",
                r#"{"sequence_name":"seq1"}"#,
                "d1",
                "iOS",
                "17",
                "1.0",
                "0.4.0",
                "tenant-a",
                now,
            )
            .await
            .unwrap();

        // Tenant B: 1 failed event
        storage
            .ingest_telemetry_error(
                "RuntimeError",
                "fail",
                None,
                "d1",
                "iOS",
                "17",
                "1.0",
                "0.4.0",
                "tenant-b",
                None,
                Some("seq1"),
            )
            .await
            .unwrap();

        // Tenant A should have 0% error rate (1 success, 0 failures)
        let rate_a = storage
            .query_error_rate("tenant-a", "seq1", 3600)
            .await
            .unwrap();
        assert_eq!(rate_a, Some(0.0));

        // Tenant B should have 100% error rate (0 success, 1 failure)
        let rate_b = storage
            .query_error_rate("tenant-b", "seq1", 3600)
            .await
            .unwrap();
        assert_eq!(rate_b, Some(1.0));
    }

    #[tokio::test]
    async fn sqlite_ingest_telemetry_events_batch_inserts_multiple() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let now = chrono::Utc::now();
        let events = vec![
            crate::TelemetryEvent {
                event_type: "InstanceCompleted".to_string(),
                payload: r#"{"sequence_name":"seq1"}"#.to_string(),
                device_id: "d1".to_string(),
                os_name: "iOS".to_string(),
                os_version: "17".to_string(),
                app_version: "1.0".to_string(),
                sdk_version: "0.4.0".to_string(),
                tenant_id: "t1".to_string(),
                created_at: now,
            },
            crate::TelemetryEvent {
                event_type: "InstanceFailed".to_string(),
                payload: r#"{"sequence_name":"seq2"}"#.to_string(),
                device_id: "d2".to_string(),
                os_name: "Android".to_string(),
                os_version: "14".to_string(),
                app_version: "2.0".to_string(),
                sdk_version: "0.4.0".to_string(),
                tenant_id: "t1".to_string(),
                created_at: now,
            },
        ];

        let count = storage
            .ingest_telemetry_events_batch(&events)
            .await
            .unwrap();
        assert_eq!(count, 2);

        let row: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM telemetry_events")
            .fetch_one(storage.pool())
            .await
            .unwrap();
        assert_eq!(row.0, 2);
    }

    #[tokio::test]
    async fn sqlite_list_rollback_policies_respects_limit() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        for i in 0..5 {
            storage
                .create_rollback_policy("t1", &format!("seq-{i}"), 0.1, 300, None, None, None)
                .await
                .unwrap();
        }

        let all = storage
            .list_rollback_policies(Some("t1"), 100)
            .await
            .unwrap();
        assert_eq!(all.len(), 5);

        let limited = storage.list_rollback_policies(Some("t1"), 2).await.unwrap();
        assert_eq!(limited.len(), 2);
    }

    #[tokio::test]
    async fn sqlite_delete_old_telemetry_events_removes_old_rows() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let old = chrono::Utc::now() - chrono::Duration::days(60);
        let recent = chrono::Utc::now();

        storage
            .ingest_telemetry_event(
                "OldEvent", "{}", "d1", "iOS", "17", "1.0", "0.4.0", "t1", old,
            )
            .await
            .unwrap();
        storage
            .ingest_telemetry_event(
                "RecentEvent",
                "{}",
                "d1",
                "iOS",
                "17",
                "1.0",
                "0.4.0",
                "t1",
                recent,
            )
            .await
            .unwrap();

        let cutoff = chrono::Utc::now() - chrono::Duration::days(30);
        let deleted = storage
            .delete_old_telemetry_events(cutoff, 100)
            .await
            .unwrap();
        assert_eq!(deleted, 1);

        let row: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM telemetry_events")
            .fetch_one(storage.pool())
            .await
            .unwrap();
        assert_eq!(row.0, 1);
    }

    #[tokio::test]
    async fn sqlite_batch_telemetry_enriches_tenant_id() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let now = chrono::Utc::now();
        let events = vec![crate::TelemetryEvent {
            event_type: "InstanceCompleted".to_string(),
            payload: r#"{"sequence_name":"seq1"}"#.to_string(),
            device_id: "d1".to_string(),
            os_name: "iOS".to_string(),
            os_version: "17".to_string(),
            app_version: "1.0".to_string(),
            sdk_version: "0.4.0".to_string(),
            tenant_id: "batch-tenant".to_string(),
            created_at: now,
        }];

        storage
            .ingest_telemetry_events_batch(&events)
            .await
            .unwrap();

        let row: (String,) =
            sqlx::query_as("SELECT payload FROM telemetry_events ORDER BY id DESC LIMIT 1")
                .fetch_one(storage.pool())
                .await
                .unwrap();
        let payload: serde_json::Value = serde_json::from_str(&row.0).unwrap();
        assert_eq!(payload["tenant_id"], "batch-tenant");
        assert_eq!(payload["sequence_name"], "seq1");
    }

    #[tokio::test]
    async fn sqlite_batch_telemetry_preserves_existing_tenant_id() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let now = chrono::Utc::now();
        let events = vec![crate::TelemetryEvent {
            event_type: "InstanceCompleted".to_string(),
            payload: r#"{"sequence_name":"s","tenant_id":"original"}"#.to_string(),
            device_id: "d1".to_string(),
            os_name: "iOS".to_string(),
            os_version: "17".to_string(),
            app_version: "1.0".to_string(),
            sdk_version: "0.4.0".to_string(),
            tenant_id: "overrider".to_string(),
            created_at: now,
        }];

        storage
            .ingest_telemetry_events_batch(&events)
            .await
            .unwrap();

        let row: (String,) =
            sqlx::query_as("SELECT payload FROM telemetry_events ORDER BY id DESC LIMIT 1")
                .fetch_one(storage.pool())
                .await
                .unwrap();
        let payload: serde_json::Value = serde_json::from_str(&row.0).unwrap();
        assert_eq!(payload["tenant_id"], "original");
    }

    #[tokio::test]
    async fn sqlite_batch_telemetry_empty_is_noop() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let count = storage.ingest_telemetry_events_batch(&[]).await.unwrap();
        assert_eq!(count, 0);
    }

    #[tokio::test]
    async fn sqlite_delete_old_telemetry_respects_limit() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let old = chrono::Utc::now() - chrono::Duration::days(60);

        for _ in 0..5 {
            storage
                .ingest_telemetry_event(
                    "OldEvent", "{}", "d1", "iOS", "17", "1.0", "0.4.0", "t1", old,
                )
                .await
                .unwrap();
        }

        let cutoff = chrono::Utc::now() - chrono::Duration::days(30);
        let deleted = storage
            .delete_old_telemetry_events(cutoff, 2)
            .await
            .unwrap();
        assert_eq!(deleted, 2);

        let row: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM telemetry_events")
            .fetch_one(storage.pool())
            .await
            .unwrap();
        assert_eq!(row.0, 3);
    }

    #[tokio::test]
    async fn update_sequence_status_roundtrip() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let seq = orch8_types::sequence::SequenceDefinition {
            embed: None,
            sub_tenant: None,
            schema: None,
            schema_version: orch8_types::sequence::SEQUENCE_SCHEMA_VERSION,
            id: SequenceId::new(),
            tenant_id: TenantId::unchecked("t1"),
            namespace: Namespace::new("default"),
            name: "status_test".into(),
            version: 1,
            deprecated: false,
            status: SequenceStatus::default(),
            blocks: vec![],
            interceptors: None,
            input_schema: None,
            sla: None,
            on_failure: None,
            on_cancel: None,
            placement: None,
            created_at: Utc::now(),
        };
        storage.create_sequence(&seq).await.unwrap();

        let loaded = storage.get_sequence(seq.id).await.unwrap().unwrap();
        assert_eq!(
            loaded.status,
            orch8_types::sequence::SequenceStatus::Production
        );

        storage
            .update_sequence_status(seq.id, "staging")
            .await
            .unwrap();
        let loaded = storage.get_sequence(seq.id).await.unwrap().unwrap();
        assert_eq!(
            loaded.status,
            orch8_types::sequence::SequenceStatus::Staging
        );

        storage
            .update_sequence_status(seq.id, "unpublished")
            .await
            .unwrap();
        let loaded = storage.get_sequence(seq.id).await.unwrap().unwrap();
        assert_eq!(
            loaded.status,
            orch8_types::sequence::SequenceStatus::Unpublished
        );
    }

    #[tokio::test]
    async fn advisory_lock_acquire_and_drop_releases() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let guard = storage.acquire_manifest_lock("tenant-1").await.unwrap();
        drop(guard);
    }

    /// Seed a sequence plus `n` instances of it (block_outputs has an FK to
    /// task_instances, so copy targets must exist as rows).
    async fn seed_instances(storage: &SqliteStorage, n: usize) -> Vec<InstanceId> {
        let now = Utc::now();
        let seq = orch8_types::sequence::SequenceDefinition {
            embed: None,
            sub_tenant: None,
            schema: None,
            schema_version: orch8_types::sequence::SEQUENCE_SCHEMA_VERSION,
            id: SequenceId::new(),
            tenant_id: TenantId::unchecked("t"),
            namespace: Namespace::new("ns"),
            name: "copy-test".into(),
            version: 1,
            deprecated: false,
            status: SequenceStatus::default(),
            blocks: vec![],
            interceptors: None,
            input_schema: None,
            sla: None,
            on_failure: None,
            on_cancel: None,
            placement: None,
            created_at: now,
        };
        storage.create_sequence(&seq).await.unwrap();

        let mut ids = Vec::with_capacity(n);
        for _ in 0..n {
            let inst = TaskInstance {
                claimed_at: None,
                sub_tenant: None,
                id: InstanceId::new(),
                sequence_id: seq.id,
                tenant_id: TenantId::unchecked("t"),
                namespace: Namespace::new("ns"),
                state: InstanceState::Running,
                next_fire_at: None,
                priority: Priority::Normal,
                timezone: "UTC".into(),
                metadata: serde_json::json!({}),
                context: ExecutionContext::default(),
                concurrency_key: None,
                max_concurrency: None,
                idempotency_key: None,
                session_id: None,
                parent_instance_id: None,
                budget: None,
                created_at: now,
                updated_at: now,
            };
            storage.create_instance(&inst).await.unwrap();
            ids.push(inst.id);
        }
        ids
    }

    fn mk_block_output(
        instance_id: InstanceId,
        block: &str,
        output_ref: Option<&str>,
        offset_secs: i64,
    ) -> orch8_types::output::BlockOutput {
        orch8_types::output::BlockOutput {
            id: Uuid::now_v7(),
            instance_id,
            block_id: BlockId::new(block),
            output: serde_json::json!({"v": block}),
            output_ref: output_ref.map(str::to_owned),
            output_size: 7,
            attempt: 2,
            created_at: Utc::now() - chrono::Duration::seconds(100 - offset_secs),
        }
    }

    #[tokio::test]
    async fn copy_block_outputs_copies_inline_rows_with_fresh_identity() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let ids = seed_instances(&storage, 2).await;
        let (src, dst) = (ids[0], ids[1]);

        let s1 = mk_block_output(src, "s1", None, 0);
        let s2 = mk_block_output(src, "s2", None, 1);
        let s3 = mk_block_output(src, "s3", None, 2);
        for o in [&s1, &s2, &s3] {
            storage.save_block_output(o).await.unwrap();
        }

        let copied = storage
            .copy_block_outputs(src, dst, &[BlockId::new("s1"), BlockId::new("s2")])
            .await
            .unwrap();
        assert_eq!(copied, 2);

        let dst_outputs = storage.get_all_outputs(dst).await.unwrap();
        assert_eq!(dst_outputs.len(), 2, "s3 was not in the copy set");
        let copy_s1 = dst_outputs
            .iter()
            .find(|o| o.block_id.as_str() == "s1")
            .unwrap();
        // Fresh primary key + dst instance_id, everything else preserved.
        assert_ne!(copy_s1.id, s1.id);
        assert_eq!(copy_s1.instance_id, dst);
        assert_eq!(copy_s1.output, s1.output);
        assert_eq!(copy_s1.attempt, s1.attempt);
        assert_eq!(copy_s1.output_size, s1.output_size);
        assert_eq!(
            copy_s1.created_at.timestamp(),
            s1.created_at.timestamp(),
            "created_at preserved so execution order survives the copy"
        );

        // Source rows untouched.
        assert_eq!(storage.get_all_outputs(src).await.unwrap().len(), 3);
    }

    #[tokio::test]
    async fn copy_block_outputs_skips_externalized_and_sentinel_rows() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let ids = seed_instances(&storage, 2).await;
        let (src, dst) = (ids[0], ids[1]);

        // s1: retry marker then a real inline output; s2: externalized only.
        storage
            .save_block_output(&mk_block_output(src, "s1", Some("__retry__"), 0))
            .await
            .unwrap();
        storage
            .save_block_output(&mk_block_output(src, "s1", None, 1))
            .await
            .unwrap();
        storage
            .save_block_output(&mk_block_output(src, "s2", Some("ext:ref"), 2))
            .await
            .unwrap();

        let copied = storage
            .copy_block_outputs(src, dst, &[BlockId::new("s1"), BlockId::new("s2")])
            .await
            .unwrap();
        assert_eq!(copied, 1, "only s1's inline row is copied");

        let dst_outputs = storage.get_all_outputs(dst).await.unwrap();
        assert_eq!(dst_outputs.len(), 1);
        assert_eq!(dst_outputs[0].block_id.as_str(), "s1");
        assert!(dst_outputs[0].output_ref.is_none());
    }

    #[tokio::test]
    async fn copy_block_outputs_empty_block_set_is_noop() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let ids = seed_instances(&storage, 2).await;
        let (src, dst) = (ids[0], ids[1]);

        storage
            .save_block_output(&mk_block_output(src, "s1", None, 0))
            .await
            .unwrap();

        let copied = storage.copy_block_outputs(src, dst, &[]).await.unwrap();
        assert_eq!(copied, 0);
        assert!(storage.get_all_outputs(dst).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn get_outputs_page_orders_and_paginates() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let ids = seed_instances(&storage, 1).await;
        let src = ids[0];

        for (i, block) in ["s1", "s2", "s3"].iter().enumerate() {
            storage
                .save_block_output(&mk_block_output(
                    src,
                    block,
                    None,
                    i64::try_from(i).unwrap(),
                ))
                .await
                .unwrap();
        }

        let page1 = storage.get_outputs_page(src, 2, 0).await.unwrap();
        assert_eq!(page1.len(), 2);
        assert_eq!(page1[0].block_id.as_str(), "s1");
        assert_eq!(page1[1].block_id.as_str(), "s2");

        let page2 = storage.get_outputs_page(src, 2, 2).await.unwrap();
        assert_eq!(page2.len(), 1);
        assert_eq!(page2[0].block_id.as_str(), "s3");

        let beyond = storage.get_outputs_page(src, 2, 5).await.unwrap();
        assert!(beyond.is_empty());
    }

    #[tokio::test]
    async fn select_output_attempt_respects_tenant_attempt_and_completion() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let id = seed_instances(&storage, 1).await[0];
        let block = BlockId::new("step");
        let mut prior = mk_block_output(id, "step", None, 0);
        prior.attempt = 1;
        let completed = mk_block_output(id, "step", None, 1);
        let ongoing = mk_block_output(id, "step", Some("__in_progress__"), 2);
        for output in [&prior, &completed, &ongoing] {
            storage.save_block_output(output).await.unwrap();
        }
        let tenant = TenantId::unchecked("t");
        for output in [&prior, &completed] {
            let selected = storage
                .get_scoped_block_output_attempt(&tenant, id, &block, output.attempt)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(selected.id, output.id);
        }
        assert!(
            storage
                .get_scoped_block_output_attempt(&TenantId::unchecked("other"), id, &block, 2)
                .await
                .unwrap()
                .is_none()
        );
    }

    /// Regression test for the deep storage review's finding that
    /// `acquire_manifest_lock`/`release_manifest_lock` were a no-op on every
    /// backend: two "publishers" racing to hold the same tenant's manifest
    /// lock must be serialized, not both admitted concurrently.
    #[tokio::test]
    async fn manifest_lock_serializes_concurrent_acquires_for_same_tenant() {
        let storage = std::sync::Arc::new(SqliteStorage::in_memory().await.unwrap());

        let guard1 = storage.acquire_manifest_lock("t1").await.unwrap();

        // A second acquire for the same tenant must not succeed while the
        // first is still held.
        let storage2 = std::sync::Arc::clone(&storage);
        let waiter = tokio::spawn(async move { storage2.acquire_manifest_lock("t1").await });

        // Give the waiter time to attempt (and fail to acquire) a few times.
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        assert!(
            !waiter.is_finished(),
            "second acquire must still be blocked while the first lock is held"
        );

        drop(guard1);

        // Now the waiter must succeed.
        let guard2 = waiter
            .await
            .unwrap()
            .expect("second acquire must succeed once the first is released");

        // Clean up: release the second acquirer's lock too.
        drop(guard2);
    }

    /// A different tenant's lock must not be blocked by another tenant's
    /// held lock.
    #[tokio::test]
    async fn manifest_lock_is_independent_per_tenant() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let guard_a = storage.acquire_manifest_lock("tenant-a").await.unwrap();

        let result = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            storage.acquire_manifest_lock("tenant-b"),
        )
        .await
        .expect("a different tenant's lock must not block on tenant-a's lock");
        let guard_b = result.unwrap();

        drop(guard_a);
        drop(guard_b);
    }

    #[tokio::test]
    async fn route_observation_migration_preserves_existing_worker_pins() {
        use orch8_types::worker::{WorkerVersionPin, version_satisfies};

        let storage = SqliteStorage::in_memory().await.unwrap();
        let now = Utc::now();
        for (handler, version) in [("numeric", "v2.2.0"), ("dated", "2026-11-18")] {
            storage
                .upsert_worker_version_pin(&WorkerVersionPin {
                    tenant_id: "migration-tenant".to_owned(),
                    handler_name: handler.to_owned(),
                    min_version: version.to_owned(),
                    created_at: now,
                    updated_at: now,
                })
                .await
                .unwrap();
        }
        sqlx::raw_sql(
            "DROP TABLE worker_route_observations;
             DROP INDEX idx_worker_registrations_route;
             DELETE FROM schema_versions WHERE version=76;",
        )
        .execute(storage.pool())
        .await
        .unwrap();
        storage.create_tables().await.unwrap();

        for (handler, compatible, incompatible) in [
            ("numeric", "2.2", "2.1.99"),
            ("dated", "2026-11-19", "2026-11-17"),
        ] {
            let pin = storage
                .get_worker_version_pin("migration-tenant", handler)
                .await
                .unwrap()
                .unwrap();
            assert!(version_satisfies(Some(compatible), &pin.min_version));
            assert!(!version_satisfies(Some(incompatible), &pin.min_version));
        }
    }

    #[tokio::test]
    async fn worker_registration_cannot_be_reassigned_across_tenants() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let first = orch8_types::worker::WorkerRegistration {
            worker_id: "shared-worker-id".into(),
            handler_name: "email".into(),
            queue_name: None,
            version: Some("tenant-a-version".into()),
            tenant_id: Some("tenant-a".into()),
            last_seen_at: Utc::now(),
            available_poll_slots: None,
        };
        storage.upsert_worker_registration(&first).await.unwrap();

        let mut hostile = first.clone();
        hostile.tenant_id = Some("tenant-b".into());
        hostile.version = Some("tenant-b-version".into());
        hostile.last_seen_at += chrono::Duration::seconds(1);
        storage.upsert_worker_registration(&hostile).await.unwrap();

        let registrations = storage.list_worker_registrations(None).await.unwrap();
        assert_eq!(registrations.len(), 1);
        assert_eq!(registrations[0].tenant_id.as_deref(), Some("tenant-a"));
        assert_eq!(
            registrations[0].version.as_deref(),
            Some("tenant-a-version")
        );
    }

    #[tokio::test]
    async fn claimed_worker_counts_are_tenant_scoped() {
        let storage = SqliteStorage::in_memory().await.unwrap();
        let instances = seed_instances(&storage, 2).await;
        sqlx::query("UPDATE task_instances SET tenant_id = 'tenant-b' WHERE id = ?1")
            .bind(instances[1].into_uuid().to_string())
            .execute(storage.pool())
            .await
            .unwrap();

        for (index, instance_id) in instances.into_iter().enumerate() {
            let now = Utc::now();
            storage
                .create_worker_task(&WorkerTask {
                    id: Uuid::now_v7(),
                    instance_id,
                    block_id: BlockId::new(format!("step-{index}")),
                    handler_name: "email".into(),
                    queue_name: None,
                    requirements: orch8_types::continuity::CapsuleRequirements::default(),
                    params: serde_json::json!({}),
                    context: serde_json::json!({}),
                    attempt: 0,
                    timeout_ms: None,
                    state: orch8_types::worker::WorkerTaskState::Claimed,
                    worker_id: Some("shared-worker-id".into()),
                    claimed_at: Some(now),
                    heartbeat_at: Some(now),
                    claim_epoch: 1,
                    resume_checkpoint: None,
                    checkpoint_seq: 0,
                    completed_at: None,
                    output: None,
                    error_message: None,
                    error_retryable: None,
                    created_at: now,
                    effect_id: None,
                    continuity_epoch: None,
                    heartbeat_timeout_secs: None,
                    wait_for_callback: false,
                    lease_secs: None,
                    carries_credentials: false,
                    claimed_runtime_kind: None,
                })
                .await
                .unwrap();
        }

        let tenant_a = TenantId::unchecked("t");
        let tenant_b = TenantId::unchecked("tenant-b");
        assert_eq!(
            storage
                .claimed_task_counts_by_worker(Some(&tenant_a))
                .await
                .unwrap(),
            vec![("shared-worker-id".into(), 1)]
        );
        assert_eq!(
            storage
                .claimed_task_counts_by_worker(Some(&tenant_b))
                .await
                .unwrap(),
            vec![("shared-worker-id".into(), 1)]
        );
        assert_eq!(
            storage.claimed_task_counts_by_worker(None).await.unwrap(),
            vec![("shared-worker-id".into(), 2)]
        );
    }
}
