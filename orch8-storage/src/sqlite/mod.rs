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
mod breaker_order;
mod capsule_activation;
mod capsule_export;
mod capsule_source_snapshot;
mod checkpoints;
mod circuit_breakers;
mod claimed_writes;
mod cloud_migration;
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
mod ownership_parking;
mod step_counter;

#[doc(hidden)]
pub use file_path::resolve_sqlite_database_path;
mod await_records;
mod deadlines;
mod instance_tx;
mod instances;
mod kv_state;
mod local_migration;
mod maintenance;
mod release_activation;
mod terminal;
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
mod resources;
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
mod worker_reports;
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

use orch8_types::error::StorageError;

use orch8_types::execution::ExecutionNode;

use orch8_types::ids::InstanceId;
use orch8_types::ids::SequenceId;
use orch8_types::ids::TenantId;

use orch8_types::instance::TaskInstance;

use orch8_types::sequence::SequenceDefinition;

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
        .after_connect(|connection, _| {
            Box::pin(async move { release_activation::install_collation(connection).await })
        })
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
                    release_activation::install_collation(connection).await?;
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
        let fresh_schema = release_activation::preflight_existing(self).await?;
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
        let mut ordering = helpers::begin_immediate(&self.pool).await?;
        let result=async {
            let installed:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM schema_versions WHERE version=97)").fetch_one(&mut *ordering).await?;
            if !installed {
                sqlx::raw_sql(include_str!("worker_breaker_order.sql")).execute(&mut *ordering).await?;
                sqlx::query("INSERT INTO schema_versions(version) VALUES(97)").execute(&mut *ordering).await?;
            }
            sqlx::raw_sql("CREATE INDEX IF NOT EXISTS idx_worker_report_native_pending ON worker_report_intents(tenant_id,instance_id) WHERE acked=0; CREATE INDEX IF NOT EXISTS idx_worker_report_continuity_pending ON worker_report_intents(tenant_id,continuity_id) WHERE acked=0;").execute(&mut *ordering).await?;
            Ok(())
        }.await;
        finish_transaction(ordering, result).await?;

        sqlx::raw_sql(include_str!("terminal_externalized.sql"))
            .execute(&self.pool)
            .await?;
        sqlx::raw_sql(include_str!("terminal_capture.sql"))
            .execute(&self.pool)
            .await?;
        sqlx::raw_sql(schema::DEADLINE_CLEAR_TRIGGER)
            .execute(&self.pool)
            .await?;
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
        sqlx::raw_sql("CREATE TRIGGER IF NOT EXISTS task_instances_mutation_version AFTER UPDATE ON task_instances WHEN NEW.mutation_version = OLD.mutation_version BEGIN UPDATE task_instances SET mutation_version=OLD.mutation_version+1 WHERE id=NEW.id; END;")
            .execute(&mut *retirement).await?;
        let retention_installed: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM schema_versions WHERE version=101)")
                .fetch_one(&mut *retirement)
                .await?;
        if !retention_installed {
            sqlx::query("INSERT OR IGNORE INTO retired_instance_ids(instance_id)
                SELECT evidence.instance_id FROM (
                    SELECT instance_id FROM instance_events
                    UNION ALL SELECT instance_id FROM instance_tx_receipts
                    UNION ALL SELECT instance_id FROM terminal_snapshots
                ) evidence WHERE NOT EXISTS (SELECT 1 FROM task_instances WHERE id=evidence.instance_id)")
                .execute(&mut *retirement).await?;
            sqlx::query("INSERT INTO schema_versions(version) VALUES(101)")
                .execute(&mut *retirement)
                .await?;
        }
        sqlx::raw_sql(include_str!("instance_retention.sql"))
            .execute(&mut *retirement)
            .await?;
        sqlx::raw_sql(include_str!("instance_event_bridge.sql"))
            .execute(&mut *retirement)
            .await?;
        sqlx::raw_sql(schema::AWAIT_CANCEL_TRIGGER)
            .execute(&mut *retirement)
            .await?;
        retirement.commit().await?;
        self.backfill_legacy_api_key_capabilities().await?;
        self.record_schema_version().await?;
        release_activation::initialize(self, fresh_schema).await?;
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

// ============================================================================
// Sub-trait 9: TelemetryStore
// ============================================================================

mod telemetry_store;

// ============================================================================
// Sub-trait 10: ResourceStore
// ============================================================================

// ResourceStore is implemented in resources.rs

// ============================================================================
// Sub-trait 11: MobileSyncStore
// ============================================================================

// MobileSyncStore is implemented in mobile_sync.rs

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
    use orch8_types::execution::NodeState;
    use orch8_types::ids::BlockId;
    use orch8_types::ids::ExecutionNodeId;
    use orch8_types::ids::Namespace;
    use orch8_types::instance::{InstanceState, Priority, TaskInstance};
    use orch8_types::sequence::{BlockDefinition, SequenceStatus, StepDef};
    use orch8_types::worker::WorkerTask;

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
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("legacy.db");
        let opts = SqliteConnectOptions::new()
            .filename(&path)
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

        // Stop the old connection before taking exclusive upgrade authority.
        // CREATE IF NOT EXISTS is a no-op on existing tables, so reconciliation
        // must recover their missing columns during the authorized file upgrade.
        pool.close().await;
        let storage =
            SqliteStorage::file_server_owned(path.to_str().unwrap(), 1, Duration::from_secs(5))
                .await
                .unwrap();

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
