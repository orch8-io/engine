use super::EncryptingStorage;
use crate::flat_step::{FlatFinish, FlatFinished, FlatPrepare, FlatPrepared, FlatRun, fingerprint};
use async_trait::async_trait;
use orch8_types::{encryption::FieldEncryptor, error::StorageError};

struct Run {
    inner: Box<dyn FlatRun>,
    crypto: EncryptingStorage,
}

pub(super) async fn begin(
    storage: &EncryptingStorage,
) -> Result<Option<Box<dyn FlatRun>>, StorageError> {
    let Some(inner) = storage.inner.begin_flat_run().await? else {
        return Ok(None);
    };
    Ok(Some(Box::new(Run {
        inner,
        crypto: EncryptingStorage {
            inner: storage.inner.clone(),
            encryptor: storage.encryptor.clone(),
            vault: storage.vault.clone(),
        },
    })))
}

impl Run {
    fn seal(
        &self,
        tenant: &orch8_types::ids::TenantId,
        instance: orch8_types::ids::InstanceId,
        operation: uuid::Uuid,
        value: &mut serde_json::Value,
    ) -> Result<(), StorageError> {
        let aad = format!("instance-events:{tenant}:{instance}:{operation}");
        *value = self
            .crypto
            .encryptor
            .encrypt_value_with_aad(value, aad.as_bytes())
            .map_err(|error| StorageError::Encryption(error.to_string()))?;
        Ok(())
    }
}

#[async_trait]
impl FlatRun for Run {
    async fn prepare(&mut self, command: &FlatPrepare) -> Result<FlatPrepared, StorageError> {
        self.prepare_encoded(command, &fingerprint("flat.prepare.v1", command)?)
            .await
    }
    async fn finish(&mut self, command: &FlatFinish) -> Result<FlatFinished, StorageError> {
        self.finish_encoded(command, &fingerprint("flat.finish.v1", command)?)
            .await
    }
    async fn prepare_encoded(
        &mut self,
        command: &FlatPrepare,
        fingerprint: &str,
    ) -> Result<FlatPrepared, StorageError> {
        let mut encoded = command.clone();
        encoded.sentinel = self
            .crypto
            .encrypt_block_output(&command.sentinel)?
            .into_owned();
        self.seal(
            &command.tenant_id,
            command.instance_id,
            command.operation_id,
            &mut encoded.event,
        )?;
        self.seal(
            &command.tenant_id,
            command.instance_id,
            command.operation_id,
            &mut encoded.sentinel_event,
        )?;
        match self.inner.prepare_encoded(&encoded, fingerprint).await? {
            FlatPrepared::Ready(mut context) => {
                if self.crypto.encryptor.requires_aad()
                    || FieldEncryptor::is_encrypted(&context.data)
                {
                    context.data = self
                        .crypto
                        .encryptor
                        .decrypt_value_with_aad(
                            &context.data,
                            &EncryptingStorage::instance_aad(command.instance_id),
                        )
                        .map_err(|error| StorageError::Encryption(error.to_string()))?;
                }
                Ok(FlatPrepared::Ready(context))
            }
            result => Ok(result),
        }
    }
    async fn finish_encoded(
        &mut self,
        command: &FlatFinish,
        fingerprint: &str,
    ) -> Result<FlatFinished, StorageError> {
        let mut encoded = command.clone();
        encoded.output = self
            .crypto
            .encrypt_block_output(&command.output)?
            .into_owned();
        for payload in [
            &mut encoded.output_event,
            &mut encoded.context_event,
            &mut encoded.sentinel_removed_event,
            &mut encoded.yield_event,
        ] {
            self.seal(
                &command.tenant_id,
                command.instance_id,
                command.operation_id,
                payload,
            )?;
        }
        self.inner.finish_encoded(&encoded, fingerprint).await
    }
}
