//! Preserve fault policy across opaque flat execution sessions.
use super::{FaultHandle, FaultStorage};
use crate::flat_step::{FlatFinish, FlatFinished, FlatPrepare, FlatPrepared, FlatRun};
use async_trait::async_trait;
use orch8_types::error::StorageError;

// Session hooks are deliberately separate from the backend method inventory.
pub(super) const METHODS: &[&str] = &[
    "flat_prepare",
    "flat_finish",
    "flat_prepare_encoded",
    "flat_finish_encoded",
];

struct FaultFlatRun {
    inner: Box<dyn FlatRun>,
    faults: FaultHandle,
}

pub(super) async fn begin(
    storage: &FaultStorage,
) -> Result<Option<Box<dyn FlatRun>>, StorageError> {
    Ok(storage.inner.begin_flat_run().await?.map(|inner| {
        Box::new(FaultFlatRun {
            inner,
            faults: storage.faults.clone(),
        }) as Box<dyn FlatRun>
    }))
}

#[async_trait]
impl FlatRun for FaultFlatRun {
    async fn prepare(&mut self, command: &FlatPrepare) -> Result<FlatPrepared, StorageError> {
        self.faults
            .intercept("flat_prepare", self.inner.prepare(command))
            .await
    }

    async fn finish(&mut self, command: &FlatFinish) -> Result<FlatFinished, StorageError> {
        self.faults
            .intercept("flat_finish", self.inner.finish(command))
            .await
    }

    async fn prepare_encoded(
        &mut self,
        command: &FlatPrepare,
        fingerprint: &str,
    ) -> Result<FlatPrepared, StorageError> {
        self.faults
            .intercept(
                "flat_prepare_encoded",
                self.inner.prepare_encoded(command, fingerprint),
            )
            .await
    }

    async fn finish_encoded(
        &mut self,
        command: &FlatFinish,
        fingerprint: &str,
    ) -> Result<FlatFinished, StorageError> {
        self.faults
            .intercept(
                "flat_finish_encoded",
                self.inner.finish_encoded(command, fingerprint),
            )
            .await
    }
}
