//! Persisted cutover for complete instance events and terminal delivery.
use crate::StorageError;

pub const WRITER_PROTOCOL: u32 = 1;
pub const POSTGRES_APPLICATION_NAME: &str = "orch8-writer-v1";
pub(crate) const GUARDED_TABLES: [&str; 7] = [
    "task_instances",
    "block_outputs",
    "execution_tree",
    "signal_inbox",
    "worker_tasks",
    "effect_receipts",
    "cluster_nodes",
];

pub(crate) fn inactive() -> StorageError {
    StorageError::Conflict("release writer protocol is not activated; stop/drain all old nodes and old database sessions, then start the current server in maintenance mode".into())
}
