//! Optional domain capabilities, independently importable from core storage.
pub mod continuity;
pub mod evaluation;
pub mod invariant;
pub mod mobile_sync;
pub mod resource;
pub use continuity::ContinuityStore;
pub use evaluation::EvaluationStore;
pub use invariant::InvariantStore;
pub use mobile_sync::MobileSyncStore;
pub use resource::ResourceStore;

use orch8_types::error::StorageError;

/// Optional domain access for a storage implementation. Limited backends can
/// implement this trait without overrides: every missing capability fails
/// explicitly instead of silently emulating a domain operation.
pub trait OptionalCapabilities: Send + Sync + 'static {
    fn resources(&self) -> Result<&dyn ResourceStore, StorageError> {
        Err(StorageError::Unsupported(
            "resource storage capability".into(),
        ))
    }
    fn mobile_sync(&self) -> Result<&dyn MobileSyncStore, StorageError> {
        Err(StorageError::Unsupported(
            "mobile sync storage capability".into(),
        ))
    }
    fn continuity(&self) -> Result<&dyn ContinuityStore, StorageError> {
        Err(StorageError::Unsupported(
            "continuity storage capability".into(),
        ))
    }
    fn invariants(&self) -> Result<&dyn InvariantStore, StorageError> {
        Err(StorageError::Unsupported(
            "invariant storage capability".into(),
        ))
    }
    fn evaluation(&self) -> Result<&dyn EvaluationStore, StorageError> {
        Err(StorageError::Unsupported(
            "evaluation storage capability".into(),
        ))
    }
}

// Route decorators by the implemented trait, so the duplicate externalized
// state method on InstanceStore keeps using the core contract.
macro_rules! domain_target {
    ($inner:expr, ResourceStore) => {
        $inner.resources()?
    };
    ($inner:expr, MobileSyncStore) => {
        $inner.mobile_sync()?
    };
    ($inner:expr, ContinuityStore) => {
        $inner.continuity()?
    };
    ($inner:expr, InvariantStore) => {
        $inner.invariants()?
    };
    ($inner:expr, EvaluationStore) => {
        $inner.evaluation()?
    };
    ($inner:expr, $core:ident) => {
        &**$inner
    };
}
pub(crate) use domain_target;

impl OptionalCapabilities for crate::sqlite::SqliteStorage {
    fn resources(&self) -> Result<&dyn ResourceStore, StorageError> {
        Ok(self)
    }
    fn mobile_sync(&self) -> Result<&dyn MobileSyncStore, StorageError> {
        Ok(self)
    }
    fn continuity(&self) -> Result<&dyn ContinuityStore, StorageError> {
        Ok(self)
    }
    fn invariants(&self) -> Result<&dyn InvariantStore, StorageError> {
        Ok(self)
    }
    fn evaluation(&self) -> Result<&dyn EvaluationStore, StorageError> {
        Ok(self)
    }
}

#[cfg(feature = "postgres")]
impl OptionalCapabilities for crate::postgres::PostgresStorage {
    fn resources(&self) -> Result<&dyn ResourceStore, StorageError> {
        Ok(self)
    }
    fn mobile_sync(&self) -> Result<&dyn MobileSyncStore, StorageError> {
        Ok(self)
    }
    fn continuity(&self) -> Result<&dyn ContinuityStore, StorageError> {
        Ok(self)
    }
    fn invariants(&self) -> Result<&dyn InvariantStore, StorageError> {
        Ok(self)
    }
    fn evaluation(&self) -> Result<&dyn EvaluationStore, StorageError> {
        Ok(self)
    }
}

/// Core workflow persistence independent of optional domain implementations.
/// Limited backends implement this contract plus unsupported optional defaults.
pub trait CoreStorage:
    crate::SequenceStore
    + crate::InstanceStore
    + crate::ExecutionTreeStore
    + crate::OutputStore
    + crate::SignalStore
    + crate::WorkerStore
    + crate::SchedulingStore
    + OptionalCapabilities
{
}

impl<T> CoreStorage for T where
    T: crate::SequenceStore
        + crate::InstanceStore
        + crate::ExecutionTreeStore
        + crate::OutputStore
        + crate::SignalStore
        + crate::WorkerStore
        + crate::SchedulingStore
        + OptionalCapabilities
{
}

#[cfg(test)]
mod limited_tests;
