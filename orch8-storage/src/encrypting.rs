//! Encrypting storage decorator.
//!
//! Wraps any `StorageBackend` and transparently encrypts sensitive fields on
//! write and decrypts on read using AES-256-GCM via [`FieldEncryptor`].

use std::borrow::Cow;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use uuid::Uuid;

use orch8_types::context::ExecutionContext;
use orch8_types::encryption::FieldEncryptor;
use orch8_types::error::StorageError;
use orch8_types::ids::{InstanceId, TenantId};
use orch8_types::instance::TaskInstance;

use crate::StorageBackend;

/// Magic header prepended to encrypted artifact blobs (`"O8ENC" || 0x01`).
/// Lets reads distinguish an encrypted blob from one written before encryption
/// was enabled, so toggling the key on doesn't render pre-existing plaintext
/// blobs unreadable. Distinctive enough that a plaintext blob is extremely
/// unlikely to start with it.
const ARTIFACT_ENC_MAGIC: &[u8] = b"O8ENC\x01";

/// Wraps a whole `impl SomeTrait for EncryptingStorage { ... }` block, where
/// each method is either:
/// - a bare signature ending in `;` -- expands to a pure pass-through
///   (`self.inner.$name(args).await`), the shape most of this decorator's
///   methods take, since most `StorageBackend` methods never touch
///   `context.data` (the only field this wrapper encrypts); or
/// - a signature with a `{ ... }` body -- a hand-written encrypting
///   override, emitted verbatim.
///
/// Collapses what would otherwise be a several-line `async fn foo(&self,
/// ...) -> R { self.inner.foo(...).await }` block into one line per
/// pass-through method, and keeps `self.inner.$name` textually present in
/// the expansion so a `grep self.inner.` coverage audit (the technique that
/// found finding M1 in the 2026-07 storage review) still surfaces every
/// pass-through, macro-expanded or not.
///
/// This is *not* a substitute for R1's original proposal (an
/// exhaustiveness-checked delegation macro via `ambassador`) -- that crate
/// turned out to be incompatible with `EncryptingStorage.inner` being a
/// trait object (`Arc<dyn StorageBackend>` never satisfies the generic
/// `Target: Trait` bound `ambassador`'s derive requires, only method-call
/// syntax gets the vtable dispatch). A newly-added trait method is *not*
/// automatically caught by this macro -- it still requires a human to add a
/// `;`-terminated line (or a hand-written encrypting override) for it.
///
/// Implementation note: this macro expands to literal `async fn` items and
/// applies `#[async_trait]` to the *result*, rather than each method calling
/// a smaller per-method macro from inside an already-`#[async_trait]`-tagged
/// block. `#[async_trait]` rewrites the literal `async fn` syntax it sees at
/// its own expansion time, which runs before any macro invocations nested
/// inside the block are expanded -- a per-method macro call would still look
/// like an opaque, non-`async fn` item to it and be left untransformed
/// (hand-rolling `#[async_trait]`'s lifetime-elaborated desugaring by hand
/// was tried and abandoned: every reference-typed argument needs its own
/// named lifetime bound to `'async_trait`, which a macro operating on
/// already-captured `$ty:ty` fragments can't inject generically). Expanding
/// to the whole block first sidesteps the ordering problem -- almost: a
/// naive single-pass expansion that itself recursively invokes
/// `passthrough_impl!` *from inside* the `#[async_trait]`-tagged block hits
/// the exact same issue one level deeper (the attribute still sees an
/// unexpanded nested macro call, not `async fn` syntax). The fix is the
/// standard "TT-muncher with accumulator" shape below: each `@munch` step
/// recurses via its own top-level macro invocation (not one nested inside an
/// attributed item), building the fully-expanded method list up in the `[$(
/// $methods:tt)*]` accumulator, and only the base case -- once every method
/// has already been expanded to literal `async fn` tokens -- emits the
/// `#[async_trait] impl { ... }` block. By then there is no macro call left
/// inside it for the attribute to fail to see.
macro_rules! passthrough_impl {
    (impl crate::$trait_name:ident for EncryptingStorage { $($body:tt)* }) => {
        passthrough_impl!(@munch [$trait_name] [] $($body)*);
    };

    // Base case: every method already expanded into the accumulator.
    (@munch [$trait_name:ident] [$($methods:tt)*]) => {
        #[async_trait]
        impl crate::$trait_name for EncryptingStorage {
            $($methods)*
        }
    };

    // Pass-through: bare signature terminated by `;`.
    (@munch [$trait_name:ident] [$($methods:tt)*] async fn $name:ident(&self $(, $arg:ident : $ty:ty)* $(,)?) -> $ret:ty ; $($rest:tt)*) => {
        passthrough_impl!(@munch [$trait_name] [$($methods)* async fn $name(&self, $($arg: $ty),*) -> $ret {
            self.inner.$name($($arg),*).await
        }] $($rest)*);
    };

    // Hand-written override: signature with an inline body, emitted as-is.
    //
    // Captures `self` via `&$self_tok:tt` rather than matching the literal
    // `&self` (as the pass-through arm above does) -- the body is emitted
    // verbatim from the call site's tokens, so its `self.` references carry
    // the call site's hygiene context. Re-emitting a *literal* `self` here
    // (as the pass-through arm safely can, since it also writes the body
    // itself) would mint a hygienically distinct `self`, and `#[async_trait]`'s
    // `self` -> `__self` rewrite then only renames one of the two, leaving
    // the other unresolved ("cannot find value `__self`"). Re-emitting the
    // captured token instead preserves its original identity.
    (@munch [$trait_name:ident] [$($methods:tt)*] async fn $name:ident(&$self_tok:tt $(, $arg:ident : $ty:ty)* $(,)?) -> $ret:ty { $($fn_body:tt)* } $($rest:tt)*) => {
        passthrough_impl!(@munch [$trait_name] [$($methods)* async fn $name(&$self_tok, $($arg: $ty),*) -> $ret { $($fn_body)* }] $($rest)*);
    };

    // Non-async override (e.g. a trait method that isn't `async fn`, like
    // `ResourceStore::artifacts_enabled`). `#[async_trait]` only transforms
    // `async fn` items and passes plain `fn` items through untouched -- but
    // the same `self`-hygiene concern as the async override arm still
    // applies (the body's `self` comes from the call site), so `self` is
    // still captured via `&$self_tok:tt` rather than matched literally.
    (@munch [$trait_name:ident] [$($methods:tt)*] fn $name:ident(&$self_tok:tt $(, $arg:ident : $ty:ty)* $(,)?) -> $ret:ty { $($fn_body:tt)* } $($rest:tt)*) => {
        passthrough_impl!(@munch [$trait_name] [$($methods)* fn $name(&$self_tok, $($arg: $ty),*) -> $ret { $($fn_body)* }] $($rest)*);
    };
}

/// Wraps an inner `StorageBackend` and encrypts/decrypts `context.data` transparently.
/// Top-level key of a BYOK vault reference stored in `externalized_state`
/// in place of the payload.
pub const VAULT_REF_KEY: &str = "_o8vault";

/// `true` iff `value` is exactly `{"_o8vault": {...}}`.
#[must_use]
pub fn is_vault_reference(value: &serde_json::Value) -> bool {
    value.as_object().is_some_and(|map| {
        map.len() == 1
            && map
                .get(VAULT_REF_KEY)
                .is_some_and(serde_json::Value::is_object)
    })
}

/// Destination for externalized payloads outside the engine database
/// (BYOK). Implemented by [`crate::vault::PayloadVault`].
#[async_trait]
pub trait ExternalPayloadVault: Send + Sync + 'static {
    /// Store `value` and return the reference persisted in its place.
    async fn seal(
        &self,
        instance_id: InstanceId,
        ref_key: &str,
        value: &serde_json::Value,
    ) -> Result<serde_json::Value, StorageError>;
    /// Resolve a reference produced by [`Self::seal`] for the same
    /// `(instance_id, ref_key)`.
    async fn open(
        &self,
        instance_id: InstanceId,
        ref_key: &str,
        reference: &serde_json::Value,
    ) -> Result<serde_json::Value, StorageError>;
}

pub struct EncryptingStorage {
    inner: Arc<dyn StorageBackend>,
    encryptor: FieldEncryptor,
    vault: Option<Arc<dyn ExternalPayloadVault>>,
}

impl EncryptingStorage {
    pub fn new(inner: Arc<dyn StorageBackend>, encryptor: FieldEncryptor) -> Self {
        Self {
            inner,
            encryptor,
            vault: None,
        }
    }

    /// Route externalized payloads to a customer-owned vault (BYOK). The
    /// database then stores only vault references.
    #[must_use]
    pub fn with_vault(mut self, vault: Arc<dyn ExternalPayloadVault>) -> Self {
        self.vault = Some(vault);
        self
    }

    /// Seal an externalized payload: into the vault when configured (the
    /// reference is stored as-is so a control plane without vault access can
    /// still list and reason about it), else encrypted in place.
    async fn seal_externalized(
        &self,
        instance_id: InstanceId,
        ref_key: &str,
        value: &serde_json::Value,
    ) -> Result<serde_json::Value, StorageError> {
        match &self.vault {
            Some(vault) if !is_vault_reference(value) => {
                vault.seal(instance_id, ref_key, value).await
            }
            Some(_) => Ok(value.clone()),
            None => self.encrypt_json_value(value),
        }
    }

    async fn prepare_externalized_instance(
        &self,
        instance: &TaskInstance,
        threshold_bytes: u32,
    ) -> Result<crate::externalizing::PreparedInstance, StorageError> {
        let mut instance = instance.clone();
        crate::externalizing::escape_literals(&mut instance.context.data);
        let payloads = self
            .prepare_externalized_context(instance.id, &mut instance.context, threshold_bytes)
            .await?;
        Ok(crate::externalizing::PreparedInstance { instance, payloads })
    }

    async fn prepare_externalized_context(
        &self,
        id: InstanceId,
        context: &mut orch8_types::context::ExecutionContext,
        threshold_bytes: u32,
    ) -> Result<Vec<(String, serde_json::Value)>, StorageError> {
        if self.is_sealed_context(id, &context.data) {
            return Ok(Vec::new());
        }
        let mut payloads = crate::externalizing::externalize_fields(
            &mut context.data,
            &id.to_string(),
            threshold_bytes,
        );
        self.encrypt_context_mut(id, context)?;
        for (key, value) in &mut payloads {
            *value = self.seal_externalized(id, key, value).await?;
        }
        Ok(payloads)
    }

    /// Inverse of [`Self::seal_externalized`]. Without a vault, a vault
    /// reference is returned unchanged (reference-only operation).
    async fn open_externalized(
        &self,
        instance_id: InstanceId,
        ref_key: &str,
        stored: &serde_json::Value,
    ) -> Result<serde_json::Value, StorageError> {
        let value = self.decrypt_json_value(stored)?;
        match &self.vault {
            Some(vault) if is_vault_reference(&value) => {
                vault.open(instance_id, ref_key, &value).await
            }
            _ => Ok(value),
        }
    }

    /// Associated data binding a `context.data` ciphertext to the instance it
    /// belongs to: the raw 16 UUID bytes of its `InstanceId`. Passed as AAD
    /// to AES-GCM so a ciphertext copied to a different row (or a different
    /// tenant's row, e.g. by an attacker with DB write access) fails to
    /// decrypt there instead of silently succeeding -- see the deep storage
    /// review's finding on AES-GCM ciphertext binding.
    fn instance_aad(id: InstanceId) -> [u8; 16] {
        *id.into_uuid().as_bytes()
    }

    /// True when `data` is a genuine ciphertext for instance `id`, i.e. it
    /// carries the `enc:` prefix *and* decrypts under this key + AAD. The
    /// prefix alone is not trusted: user plaintext such as the string
    /// `"enc:v1:hello"` would otherwise be stored verbatim as if it were
    /// already encrypted, then fail every read (including the claim path).
    /// Such values are encrypted like any other plaintext instead, so they
    /// round-trip unchanged (reads decrypt exactly one layer).
    fn is_sealed_context(&self, id: InstanceId, data: &serde_json::Value) -> bool {
        FieldEncryptor::is_encrypted(data)
            && self
                .encryptor
                .decrypt_value_with_aad(data, &Self::instance_aad(id))
                .is_ok()
    }

    /// [`Self::is_sealed_context`] for values encrypted without AAD
    /// (block outputs, signal payloads, worker tasks, externalized state).
    fn is_sealed_value(&self, value: &serde_json::Value) -> bool {
        FieldEncryptor::is_encrypted(value) && self.encryptor.decrypt_value(value).is_ok()
    }

    /// Encrypt `context.data` on a `TaskInstance`, returning a `Cow` so callers
    /// can pass the result straight through when encryption is unnecessary.
    ///
    /// If `context.data` is already a genuine ciphertext for this instance
    /// (see [`Self::is_sealed_context`]), the instance is returned borrowed (no clone, no re-encryption -- re-encrypting would
    /// produce a layered payload that `decrypt_value` cannot unwrap in a
    /// single pass, silently corrupting round-trips).
    fn encrypt_instance<'a>(
        &self,
        instance: &'a TaskInstance,
    ) -> Result<Cow<'a, TaskInstance>, StorageError> {
        if self.is_sealed_context(instance.id, &instance.context.data) {
            return Ok(Cow::Borrowed(instance));
        }
        let mut inst = instance.clone();
        let aad = Self::instance_aad(instance.id);
        inst.context.data = self
            .encryptor
            .encrypt_value_with_aad(&inst.context.data, &aad)
            .map_err(|e| StorageError::Encryption(e.to_string()))?;
        Ok(Cow::Owned(inst))
    }

    /// Encrypt `context.data` on an `ExecutionContext`, bound to `id` via AAD.
    /// Same guard as `encrypt_instance`: already-encrypted payloads
    /// short-circuit with a borrowed reference.
    fn encrypt_context<'a>(
        &self,
        id: InstanceId,
        context: &'a ExecutionContext,
    ) -> Result<Cow<'a, ExecutionContext>, StorageError> {
        if self.is_sealed_context(id, &context.data) {
            return Ok(Cow::Borrowed(context));
        }
        let mut ctx = context.clone();
        let aad = Self::instance_aad(id);
        ctx.data = self
            .encryptor
            .encrypt_value_with_aad(&ctx.data, &aad)
            .map_err(|e| StorageError::Encryption(e.to_string()))?;
        Ok(Cow::Owned(ctx))
    }

    /// Encrypt `context.data` on an `ExecutionContext` in-place (bound to
    /// `id` via AAD), avoiding clones.
    fn encrypt_context_mut(
        &self,
        id: InstanceId,
        context: &mut ExecutionContext,
    ) -> Result<(), StorageError> {
        if !self.is_sealed_context(id, &context.data) {
            let aad = Self::instance_aad(id);
            context.data = self
                .encryptor
                .encrypt_value_with_aad(&context.data, &aad)
                .map_err(|e| StorageError::Encryption(e.to_string()))?;
        }
        Ok(())
    }

    /// Encrypt an arbitrary JSON value (used for externalized-state payloads,
    /// which are not part of `context.data` but hold the same class of data
    /// once a field has been swapped out for a marker). No-op if already
    /// encrypted, mirroring `encrypt_context`'s double-encryption guard.
    fn encrypt_json_value(
        &self,
        value: &serde_json::Value,
    ) -> Result<serde_json::Value, StorageError> {
        if self.is_sealed_value(value) {
            return Ok(value.clone());
        }
        self.encryptor
            .encrypt_value(value)
            .map_err(|e| StorageError::Encryption(e.to_string()))
    }

    /// Decrypt an arbitrary JSON value produced by `encrypt_json_value`.
    /// Returns the input unchanged if it was never encrypted (payloads
    /// written before encryption was enabled stay readable).
    fn decrypt_json_value(
        &self,
        value: &serde_json::Value,
    ) -> Result<serde_json::Value, StorageError> {
        if FieldEncryptor::is_encrypted(value) {
            return self
                .encryptor
                .decrypt_value(value)
                .map_err(|e| StorageError::Encryption(e.to_string()));
        }
        Ok(value.clone())
    }

    fn seal_federation_call(
        &self,
        call: &orch8_types::federation::FederationCall,
    ) -> Result<orch8_types::federation::FederationCall, StorageError> {
        let mut sealed = call.clone();
        sealed.input = self.encrypt_json_value(&call.input)?;
        if let Some(result) = &call.result {
            sealed.result = Some(self.encrypt_json_value(result)?);
        }
        Ok(sealed)
    }

    fn open_federation_call(
        &self,
        mut call: orch8_types::federation::FederationCall,
    ) -> Result<orch8_types::federation::FederationCall, StorageError> {
        call.input = self.decrypt_json_value(&call.input)?;
        if let Some(result) = &call.result {
            call.result = Some(self.decrypt_json_value(result)?);
        }
        Ok(call)
    }

    fn encrypt_what_if_run(
        &self,
        run: &orch8_types::continuity_advanced::WhatIfRunRecord,
    ) -> Result<orch8_types::continuity_advanced::WhatIfRunRecord, StorageError> {
        let mut encrypted = run.clone();
        let scenario = &mut encrypted.scenario;
        scenario.context_patch = self.encrypt_json_value(&scenario.context_patch)?;
        scenario.config_patch = self.encrypt_json_value(&scenario.config_patch)?;
        scenario.output_overrides = self.encrypt_json_value(&scenario.output_overrides)?;
        scenario.handler_mocks = self.encrypt_json_value(&scenario.handler_mocks)?;
        scenario.block_param_overrides =
            self.encrypt_json_value(&scenario.block_param_overrides)?;
        for signal in &mut scenario.signals {
            signal.payload = self.encrypt_json_value(&signal.payload)?;
        }
        encrypted.summary = self.encrypt_json_value(&encrypted.summary)?;
        Ok(encrypted)
    }

    fn decrypt_what_if_run(
        &self,
        mut run: orch8_types::continuity_advanced::WhatIfRunRecord,
    ) -> Result<orch8_types::continuity_advanced::WhatIfRunRecord, StorageError> {
        let scenario = &mut run.scenario;
        scenario.context_patch = self.decrypt_json_value(&scenario.context_patch)?;
        scenario.config_patch = self.decrypt_json_value(&scenario.config_patch)?;
        scenario.output_overrides = self.decrypt_json_value(&scenario.output_overrides)?;
        scenario.handler_mocks = self.decrypt_json_value(&scenario.handler_mocks)?;
        scenario.block_param_overrides =
            self.decrypt_json_value(&scenario.block_param_overrides)?;
        for signal in &mut scenario.signals {
            signal.payload = self.decrypt_json_value(&signal.payload)?;
        }
        run.summary = self.decrypt_json_value(&run.summary)?;
        Ok(run)
    }

    async fn open_source_snapshot(
        &self,
        snapshot: &mut crate::capsule_export::CapsuleSourceSnapshot,
    ) -> Result<(), StorageError> {
        self.decrypt_instance(&mut snapshot.instance)?;
        snapshot.checkpoint.checkpoint_data =
            self.decrypt_json_value(&snapshot.checkpoint.checkpoint_data)?;
        for output in &mut snapshot.outputs {
            self.decrypt_block_output(output)?;
        }
        let mut budget = crate::capsule_export::CaptureBudget::new();
        budget.add(&snapshot.instance)?;
        budget.add(&snapshot.outputs)?;
        for entry in &mut snapshot.execution_state.payloads {
            entry.payload = self
                .open_externalized(entry.instance_id, &entry.ref_key, &entry.payload)
                .await?;
            budget.add(&entry.payload)?;
        }
        Ok(())
    }

    fn encrypt_live_migration(
        &self,
        record: &orch8_types::continuity_advanced::LiveMigrationRecord,
    ) -> Result<orch8_types::continuity_advanced::LiveMigrationRecord, StorageError> {
        let mut encrypted = record.clone();
        encrypted.source_checkpoint.checkpoint_data =
            self.encrypt_json_value(&encrypted.source_checkpoint.checkpoint_data)?;
        encrypted.source_context = self.encrypt_json_value(&encrypted.source_context)?;
        Ok(encrypted)
    }

    fn decrypt_live_migration(
        &self,
        mut record: orch8_types::continuity_advanced::LiveMigrationRecord,
    ) -> Result<orch8_types::continuity_advanced::LiveMigrationRecord, StorageError> {
        record.source_checkpoint.checkpoint_data =
            self.decrypt_json_value(&record.source_checkpoint.checkpoint_data)?;
        record.source_context = self.decrypt_json_value(&record.source_context)?;
        Ok(record)
    }

    fn encrypt_compensation_run(
        &self,
        run: &orch8_types::continuity_advanced::CompensationRunRecord,
    ) -> Result<orch8_types::continuity_advanced::CompensationRunRecord, StorageError> {
        let mut encrypted = run.clone();
        for step in &mut encrypted.steps {
            step.plan.params = self.encrypt_json_value(&step.plan.params)?;
            step.provider_receipt_id = step
                .provider_receipt_id
                .as_deref()
                .map(|value| self.encrypt_string_field(value))
                .transpose()?;
            step.error = step
                .error
                .as_deref()
                .map(|value| self.encrypt_string_field(value))
                .transpose()?;
        }
        Ok(encrypted)
    }

    fn decrypt_compensation_run(
        &self,
        mut run: orch8_types::continuity_advanced::CompensationRunRecord,
    ) -> Result<orch8_types::continuity_advanced::CompensationRunRecord, StorageError> {
        for step in &mut run.steps {
            step.plan.params = self.decrypt_json_value(&step.plan.params)?;
            step.provider_receipt_id = step
                .provider_receipt_id
                .as_deref()
                .map(|value| self.decrypt_string_field(value))
                .transpose()?;
            step.error = step
                .error
                .as_deref()
                .map(|value| self.decrypt_string_field(value))
                .transpose()?;
        }
        Ok(run)
    }

    async fn encrypt_snapshot(
        &self,
        snapshot: &crate::restore::InstanceSnapshot,
    ) -> Result<crate::restore::InstanceSnapshot, StorageError> {
        let instance = self.encrypt_instance(&snapshot.instance)?.into_owned();
        let outputs = snapshot
            .outputs
            .iter()
            .map(|output| {
                self.encrypt_block_output(output)
                    .map(std::borrow::Cow::into_owned)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut payloads = Vec::with_capacity(snapshot.payloads.len());
        for entry in &snapshot.payloads {
            let mut sealed = entry.clone();
            sealed.payload = self
                .seal_externalized(entry.instance_id, &entry.ref_key, &entry.payload)
                .await?;
            payloads.push(sealed);
        }
        Ok(crate::restore::InstanceSnapshot {
            instance,
            nodes: snapshot.nodes.clone(),
            outputs,
            payloads,
        })
    }

    /// Encrypt `BlockOutput.output` -- handler results (LLM responses, HTTP
    /// bodies, etc.) are the same data class as `context.data`, so they get
    /// the same at-rest protection. Returns a borrowed `Cow` when the value
    /// is already encrypted (e.g. a copy/retry of a previously-saved output).
    fn encrypt_block_output<'a>(
        &self,
        output: &'a orch8_types::output::BlockOutput,
    ) -> Result<Cow<'a, orch8_types::output::BlockOutput>, StorageError> {
        if self.is_sealed_value(&output.output) {
            return Ok(Cow::Borrowed(output));
        }
        let mut o = output.clone();
        o.output = self.encrypt_json_value(&o.output)?;
        Ok(Cow::Owned(o))
    }

    /// Decrypt `BlockOutput.output` in place after a read.
    fn decrypt_block_output(
        &self,
        output: &mut orch8_types::output::BlockOutput,
    ) -> Result<(), StorageError> {
        output.output = self.decrypt_json_value(&output.output)?;
        Ok(())
    }

    /// Encrypt `Signal.payload`. Update-context signals carry a full
    /// `ExecutionContext` snapshot -- the same data class as `context.data`
    /// -- so the queued payload gets the same protection rather than sitting
    /// in `signal_inbox` as plaintext until delivery.
    fn encrypt_signal<'a>(
        &self,
        signal: &'a orch8_types::signal::Signal,
    ) -> Result<Cow<'a, orch8_types::signal::Signal>, StorageError> {
        if self.is_sealed_value(&signal.payload) {
            return Ok(Cow::Borrowed(signal));
        }
        let mut s = signal.clone();
        s.payload = self.encrypt_json_value(&s.payload)?;
        Ok(Cow::Owned(s))
    }

    /// Decrypt `Signal.payload` in place after a read.
    fn decrypt_signal(&self, signal: &mut orch8_types::signal::Signal) -> Result<(), StorageError> {
        signal.payload = self.decrypt_json_value(&signal.payload)?;
        Ok(())
    }

    /// Encrypt a `WorkerTask`'s `params`, `context` (a serialized
    /// `ExecutionContext` snapshot dispatched to external workers) and
    /// `output` fields. Same data class as `context.data` -- an external
    /// worker dispatch shouldn't hand a decrypted context snapshot to a
    /// third-party process while at-rest storage is encrypted.
    fn encrypt_worker_task<'a>(
        &self,
        task: &'a orch8_types::worker::WorkerTask,
    ) -> Result<Cow<'a, orch8_types::worker::WorkerTask>, StorageError> {
        if self.is_sealed_value(&task.params)
            && self.is_sealed_value(&task.context)
            && task.output.as_ref().is_none_or(|v| self.is_sealed_value(v))
            && task
                .resume_checkpoint
                .as_ref()
                .is_none_or(|v| self.is_sealed_value(v))
        {
            return Ok(Cow::Borrowed(task));
        }
        let mut t = task.clone();
        t.params = self.encrypt_json_value(&t.params)?;
        t.context = self.encrypt_json_value(&t.context)?;
        if let Some(ref output) = t.output {
            t.output = Some(self.encrypt_json_value(output)?);
        }
        if let Some(ref checkpoint) = t.resume_checkpoint {
            t.resume_checkpoint = Some(self.encrypt_json_value(checkpoint)?);
        }
        Ok(Cow::Owned(t))
    }

    /// Decrypt a `WorkerTask`'s `params`, `context` and `output` fields in place.
    fn decrypt_worker_task(
        &self,
        task: &mut orch8_types::worker::WorkerTask,
    ) -> Result<(), StorageError> {
        task.params = self.decrypt_json_value(&task.params)?;
        task.context = self.decrypt_json_value(&task.context)?;
        if let Some(ref output) = task.output {
            task.output = Some(self.decrypt_json_value(output)?);
        }
        if let Some(ref checkpoint) = task.resume_checkpoint {
            task.resume_checkpoint = Some(self.decrypt_json_value(checkpoint)?);
        }
        Ok(())
    }

    fn decrypt_instance(&self, instance: &mut TaskInstance) -> Result<(), StorageError> {
        // Under `require_aad()` plaintext `context.data` at rest is rejected
        // (M1), so the decryptor must see it; otherwise plaintext passes
        // through without a clone.
        if self.encryptor.requires_aad() || FieldEncryptor::is_encrypted(&instance.context.data) {
            let aad = Self::instance_aad(instance.id);
            instance.context.data = self
                .encryptor
                .decrypt_value_with_aad(&instance.context.data, &aad)
                .map_err(|e| StorageError::Encryption(e.to_string()))?;
        }
        Ok(())
    }

    fn decrypt_instances(&self, instances: &mut [TaskInstance]) -> Result<(), StorageError> {
        for inst in instances.iter_mut() {
            self.decrypt_instance(inst)?;
        }
        Ok(())
    }

    /// Encrypt the `value` and `refresh_token` fields of a credential before storage.
    fn encrypt_credential(
        &self,
        credential: &orch8_types::credential::CredentialDef,
    ) -> Result<orch8_types::credential::CredentialDef, StorageError> {
        let mut cred = credential.clone();
        let plain_value = serde_json::Value::String(cred.value.expose().to_string());
        // Guard against double-encryption (parity with encrypt_instance /
        // encrypt_context): a value already carrying the `enc:` magic must not
        // be wrapped again, or decrypt_credential would hand the handler an
        // `enc:…` blob as a live credential and the third-party call fails.
        if !orch8_types::encryption::FieldEncryptor::is_encrypted(&plain_value) {
            let encrypted_value = self
                .encryptor
                .encrypt_value(&plain_value)
                .map_err(|e| StorageError::Encryption(format!("credential: {e}")))?;
            if let serde_json::Value::String(s) = encrypted_value {
                cred.value = orch8_types::config::SecretString::new(s);
            }
        }
        if let Some(ref rt) = cred.refresh_token {
            let plain_rt = serde_json::Value::String(rt.expose().to_string());
            if !orch8_types::encryption::FieldEncryptor::is_encrypted(&plain_rt) {
                let encrypted_rt = self
                    .encryptor
                    .encrypt_value(&plain_rt)
                    .map_err(|e| StorageError::Encryption(format!("credential: {e}")))?;
                if let serde_json::Value::String(s) = encrypted_rt {
                    cred.refresh_token = Some(orch8_types::config::SecretString::new(s));
                }
            }
        }
        Ok(cred)
    }

    /// Decrypt the `value` and `refresh_token` fields of a credential after reading.
    ///
    /// Deliberately lenient (not [`FieldEncryptor::decrypt_value_strict`]):
    /// a credential written before encryption was enabled for this
    /// deployment is legitimately plaintext at rest, and must keep reading
    /// back unchanged (see `credential_plaintext_passthrough_on_read` in
    /// `orch8-storage/tests/encrypting_coverage.rs`) rather than erroring on
    /// every read until it happens to be re-saved.
    fn decrypt_credential(
        &self,
        credential: &mut orch8_types::credential::CredentialDef,
    ) -> Result<(), StorageError> {
        let val = serde_json::Value::String(credential.value.expose().to_string());
        if orch8_types::encryption::FieldEncryptor::is_encrypted(&val) {
            let decrypted = self
                .encryptor
                .decrypt_value(&val)
                .map_err(|e| StorageError::Encryption(format!("credential: {e}")))?;
            if let serde_json::Value::String(s) = decrypted {
                credential.value = orch8_types::config::SecretString::new(s);
            }
        }
        if let Some(ref rt) = credential.refresh_token {
            let rt_val = serde_json::Value::String(rt.expose().to_string());
            if orch8_types::encryption::FieldEncryptor::is_encrypted(&rt_val) {
                let decrypted = self
                    .encryptor
                    .decrypt_value(&rt_val)
                    .map_err(|e| StorageError::Encryption(format!("credential: {e}")))?;
                if let serde_json::Value::String(s) = decrypted {
                    credential.refresh_token = Some(orch8_types::config::SecretString::new(s));
                }
            }
        }
        Ok(())
    }

    /// Encrypt `TriggerDef.secret` (HMAC webhook key) before write. Other
    /// fields are returned unchanged.
    fn encrypt_trigger(
        &self,
        trigger: &orch8_types::trigger::TriggerDef,
    ) -> Result<orch8_types::trigger::TriggerDef, StorageError> {
        let mut t = trigger.clone();
        if let Some(secret) = t.secret.as_ref() {
            let enc = self.encrypt_string_field(secret.expose())?;
            t.secret = Some(orch8_types::config::SecretString::new(enc));
        }
        Ok(t)
    }

    /// Decrypt `TriggerDef.secret` after read (no-op if it was stored before
    /// encryption was enabled).
    fn decrypt_trigger(
        &self,
        trigger: &mut orch8_types::trigger::TriggerDef,
    ) -> Result<(), StorageError> {
        if let Some(secret) = trigger.secret.as_ref() {
            let dec = self.decrypt_string_field(secret.expose())?;
            trigger.secret = Some(orch8_types::config::SecretString::new(dec));
        }
        Ok(())
    }

    /// Encrypt a plaintext string field for at-rest storage. No-op (returns the
    /// input) if it is already encrypted. Used for opaque secret-bearing string
    /// columns (trigger secrets, mobile-command payloads).
    fn encrypt_string_field(&self, plain: &str) -> Result<String, StorageError> {
        let val = serde_json::Value::String(plain.to_string());
        if orch8_types::encryption::FieldEncryptor::is_encrypted(&val) {
            return Ok(plain.to_string());
        }
        match self
            .encryptor
            .encrypt_value(&val)
            .map_err(|e| StorageError::Encryption(format!("field: {e}")))?
        {
            serde_json::Value::String(s) => Ok(s),
            _ => Ok(plain.to_string()),
        }
    }

    /// Decrypt a string field encrypted by [`Self::encrypt_string_field`].
    /// Returns the input unchanged if it was not encrypted (blobs written
    /// before encryption was enabled stay readable).
    fn decrypt_string_field(&self, stored: &str) -> Result<String, StorageError> {
        let val = serde_json::Value::String(stored.to_string());
        if !orch8_types::encryption::FieldEncryptor::is_encrypted(&val) {
            return Ok(stored.to_string());
        }
        match self
            .encryptor
            .decrypt_value(&val)
            .map_err(|e| StorageError::Encryption(format!("field: {e}")))?
        {
            serde_json::Value::String(s) => Ok(s),
            _ => Ok(stored.to_string()),
        }
    }

    fn encrypt_queue_dispatch(
        &self,
        config: &orch8_types::queue_dispatch::QueueDispatchConfig,
    ) -> Result<orch8_types::queue_dispatch::QueueDispatchConfig, StorageError> {
        let mut encrypted = config.clone();
        if let Some(secret) = config.secret.as_deref() {
            encrypted.secret = Some(self.encrypt_string_field(secret)?);
        }
        Ok(encrypted)
    }

    fn decrypt_queue_dispatch(
        &self,
        mut config: orch8_types::queue_dispatch::QueueDispatchConfig,
    ) -> Result<orch8_types::queue_dispatch::QueueDispatchConfig, StorageError> {
        if let Some(secret) = config.secret.as_deref() {
            config.secret = Some(self.decrypt_string_field(secret)?);
        }
        Ok(config)
    }
}

// ============================================================================
// Sub-trait 1: SequenceStore -- pure pass-through
// ============================================================================

passthrough_impl! {
    impl crate::SequenceStore for EncryptingStorage {
        async fn create_sequence(&self, seq: &orch8_types::sequence::SequenceDefinition) -> Result<(), StorageError>;
        async fn get_sequence(&self, id: orch8_types::ids::SequenceId) -> Result<Option<orch8_types::sequence::SequenceDefinition>, StorageError>;
        async fn get_sequences(&self, ids: &[orch8_types::ids::SequenceId]) -> Result<Vec<orch8_types::sequence::SequenceDefinition>, StorageError>;
        async fn get_sequence_by_name(&self, tenant_id: &orch8_types::ids::TenantId, namespace: &orch8_types::ids::Namespace, name: &str, version: Option<i32>) -> Result<Option<orch8_types::sequence::SequenceDefinition>, StorageError>;
        async fn list_sequence_versions(&self, tenant_id: &orch8_types::ids::TenantId, namespace: &orch8_types::ids::Namespace, name: &str) -> Result<Vec<orch8_types::sequence::SequenceDefinition>, StorageError>;
        async fn list_sequences(&self, tenant_id: Option<&orch8_types::ids::TenantId>, namespace: Option<&orch8_types::ids::Namespace>, limit: u32, offset: u32) -> Result<Vec<orch8_types::sequence::SequenceDefinition>, StorageError>;
        async fn list_embed_visible_sequences(&self, tenant_id: &orch8_types::ids::TenantId, sub_tenant: &str, tenant_level: &crate::EmbedTenantLevel, limit: u32) -> Result<Vec<orch8_types::sequence::SequenceDefinition>, StorageError>;
        async fn count_sub_tenant_sequence_names(&self, tenant_id: &orch8_types::ids::TenantId, sub_tenant: &str) -> Result<u64, StorageError>;
        async fn deprecate_sequence(&self, id: orch8_types::ids::SequenceId) -> Result<(), StorageError>;
        async fn update_sequence_status(&self, id: orch8_types::ids::SequenceId, status: &str) -> Result<(), StorageError>;
        async fn delete_sequence(&self, id: orch8_types::ids::SequenceId) -> Result<(), StorageError>;
        // Must delegate explicitly -- without this override, the trait default
        // (delete then create, two separate writes) shadows the inner
        // backend's atomic single-transaction replace whenever encryption is
        // enabled. Still a pure pass-through, just one that must be listed.
        async fn replace_sequence(&self, old_id: orch8_types::ids::SequenceId, new: &orch8_types::sequence::SequenceDefinition) -> Result<(), StorageError>;
        async fn acquire_manifest_lock(&self, tenant_id: &str) -> Result<crate::ManifestLockGuard, StorageError>;
        async fn create_release(&self, release: &orch8_types::release::WorkflowRelease) -> Result<(), StorageError>;
        async fn get_release(&self, id: Uuid) -> Result<Option<orch8_types::release::WorkflowRelease>, StorageError>;
        async fn list_releases(&self, tenant_id: Option<&orch8_types::ids::TenantId>, limit: u32) -> Result<Vec<orch8_types::release::WorkflowRelease>, StorageError>;
        async fn list_release_page(&self, tenant: &orch8_types::ids::TenantId, query: &crate::release_inventory::ReleasePageFilter, limit: u32) -> Result<Vec<orch8_types::release::WorkflowRelease>, StorageError>;
        async fn list_release_terminal_states(&self, release: &orch8_types::release::WorkflowRelease, variant: orch8_types::release::ReleaseVariant, limit: u32) -> Result<Vec<orch8_types::instance::InstanceState>, StorageError>;
        async fn list_release_terminal_runs(&self, release: &orch8_types::release::WorkflowRelease, variant: orch8_types::release::ReleaseVariant, limit: u32) -> Result<Option<Vec<(Uuid, orch8_types::instance::InstanceState)>>, StorageError>;
        async fn cas_release_state(&self, id: Uuid, expected: orch8_types::release::ReleaseState, next: orch8_types::release::ReleaseState, canary_percent: Option<u8>, canary_started_at: Option<chrono::DateTime<chrono::Utc>>) -> Result<bool, StorageError>;
        async fn cas_release_state_with_executors(&self, release: &orch8_types::release::WorkflowRelease, next: orch8_types::release::ReleaseState, canary_percent: Option<u8>, executors: &[Uuid]) -> Result<bool, StorageError>;
        async fn cas_release_target(&self, release: &orch8_types::release::WorkflowRelease, target: Option<&orch8_types::release::ReleaseTarget>) -> Result<bool, StorageError>;
        async fn set_release_validation_summary(&self, id: Uuid, summary: &serde_json::Value) -> Result<(), StorageError>;
        async fn record_release_decision(&self, decision: &orch8_types::release::ReleaseDecision) -> Result<(), StorageError>;
        async fn list_release_decisions(&self, release_id: Uuid) -> Result<Vec<orch8_types::release::ReleaseDecision>, StorageError>;
        async fn find_routing_release_for_sequence(&self, baseline_sequence_id: orch8_types::ids::SequenceId) -> Result<Option<orch8_types::release::WorkflowRelease>, StorageError>;
    }
}

passthrough_impl! {
    impl crate::ContinuityStore for EncryptingStorage {
    async fn is_delegation_proxy_quarantined(&self, instance_id: orch8_types::ids::InstanceId) -> Result<bool, StorageError>;
    async fn get_published_delegation_input(&self,tenant:&orch8_types::ids::TenantId,task:uuid::Uuid)->Result<Option<crate::delegation_input::PublishedDelegationInput>,StorageError>{
        let Some(mut input)=self.inner.get_published_delegation_input(tenant,task).await? else {return Ok(None)};
        input.stored_input=self.decrypt_json_value(&input.stored_input).map_err(|_| crate::delegation_input::invalid())?;
        Ok(Some(input))
    }
    async fn get_published_delegation_definition(&self,tenant:&orch8_types::ids::TenantId,task:uuid::Uuid)->Result<Option<crate::delegation_definition::PublishedDelegationDefinition>,StorageError>;
    async fn get_delegation_publication(&self,tenant:&orch8_types::ids::TenantId,id:uuid::Uuid)->Result<Option<crate::delegation_publication::DelegationPublication>,StorageError>;
    async fn publish_delegation(&self,intent:&crate::delegation_publication::DelegationPublishIntent)->Result<crate::delegation_publication::DelegationPublishResult,StorageError>{
        let task=self.encrypt_worker_task(&intent.task)?.into_owned();
        let parent=self.encrypt_instance(&intent.parent)?.into_owned();
        let input=self.encrypt_json_value(&intent.stored_input)?;
        self.inner.publish_delegation(&intent.clone().sealed(task,parent,input)?).await
    }

        async fn is_physical_instance_retired(&self, instance_id: orch8_types::ids::InstanceId) -> Result<bool, StorageError>;
        async fn create_continuity_execution(&self, execution: &orch8_types::continuity::ContinuityExecution) -> Result<(), StorageError>;
        async fn get_continuity_execution(&self, tenant_id: &orch8_types::ids::TenantId, id: orch8_types::continuity::ContinuityId) -> Result<Option<orch8_types::continuity::ContinuityExecution>, StorageError>;
        async fn get_continuity_execution_by_instance(&self, tenant_id: &orch8_types::ids::TenantId, instance_id: orch8_types::ids::InstanceId) -> Result<Option<orch8_types::continuity::ContinuityExecution>, StorageError>;
        async fn get_continuity_execution_touching_instance(&self, tenant_id: &orch8_types::ids::TenantId, instance_id: orch8_types::ids::InstanceId) -> Result<Option<orch8_types::continuity::ContinuityExecution>, StorageError>;
        async fn list_continuity_locations(&self, tenant_id: &orch8_types::ids::TenantId, continuity_id: orch8_types::continuity::ContinuityId, limit: u32) -> Result<Vec<orch8_types::continuity::ContinuityLocation>, StorageError>;
        async fn cas_continuity_owner(&self, tenant_id: &orch8_types::ids::TenantId, id: orch8_types::continuity::ContinuityId, expected_epoch: orch8_types::continuity::ExecutionEpoch, expected_owner: orch8_types::continuity::RuntimeId, next: &orch8_types::continuity::ContinuityExecution) -> Result<bool, StorageError>;
        async fn release_migrated_instance(&self, staged: &orch8_types::continuity::ContinuityExecution, state: &orch8_types::migration::MigratedInstanceState) -> Result<bool, StorageError> {
            let mut state = state.clone();
            for key in &mut state.instance_kv {
                key.value = self.encrypt_json_value(&key.value)?;
            }
            for checkpoint in &mut state.checkpoints {
                checkpoint.checkpoint_data = self.encrypt_json_value(&checkpoint.checkpoint_data)?;
            }
            self.inner.release_migrated_instance(staged, &state).await
        }
        async fn create_handoff(&self, handoff: &orch8_types::continuity::ExecutionHandoff) -> Result<(), StorageError>;
        async fn get_handoff(&self, tenant_id: &orch8_types::ids::TenantId, id: orch8_types::continuity::HandoffId) -> Result<Option<orch8_types::continuity::ExecutionHandoff>, StorageError>;
        async fn list_handoffs(&self, tenant_id: &orch8_types::ids::TenantId, continuity_id: orch8_types::continuity::ContinuityId, before: Option<orch8_types::continuity::HandoffId>, limit: u32) -> Result<Vec<orch8_types::continuity::HandoffSummary>, StorageError>;
        async fn cas_handoff(&self, tenant_id: &orch8_types::ids::TenantId, id: orch8_types::continuity::HandoffId, expected_state: orch8_types::continuity::HandoffState, expected_version: u64, next: &orch8_types::continuity::ExecutionHandoff) -> Result<bool, StorageError>;
        async fn accept_handoff(&self, tenant_id: &orch8_types::ids::TenantId, expected_handoff: &orch8_types::continuity::ExecutionHandoff, accepted_handoff: &orch8_types::continuity::ExecutionHandoff, expected_execution: &orch8_types::continuity::ContinuityExecution, accepted_execution: &orch8_types::continuity::ContinuityExecution) -> Result<bool, StorageError>;
        async fn commit_handoff_export(&self, tenant_id: &orch8_types::ids::TenantId, expected_handoff: &orch8_types::continuity::ExecutionHandoff, exported_handoff: &orch8_types::continuity::ExecutionHandoff, expected_execution: &orch8_types::continuity::ContinuityExecution, transferring_execution: &orch8_types::continuity::ContinuityExecution) -> Result<bool, StorageError>;
        async fn commit_handoff_export_with_provenance(&self, tenant_id: &orch8_types::ids::TenantId, expected_handoff: &orch8_types::continuity::ExecutionHandoff, exported_handoff: &orch8_types::continuity::ExecutionHandoff, expected_execution: &orch8_types::continuity::ContinuityExecution, transferring_execution: &orch8_types::continuity::ContinuityExecution, provenance: &orch8_types::continuity::ProvenanceEntry) -> Result<bool, StorageError>;
        async fn resume_handoff(&self, tenant_id: &orch8_types::ids::TenantId, expected_handoff: &orch8_types::continuity::ExecutionHandoff, resumed_handoff: &orch8_types::continuity::ExecutionHandoff, destination_instance_id: orch8_types::ids::InstanceId) -> Result<bool, StorageError>;
        async fn save_capsule_manifest(&self, manifest: &orch8_types::continuity::CapsuleManifest) -> Result<(), StorageError>;
        async fn get_capsule_manifest(&self, tenant_id: &orch8_types::ids::TenantId, id: orch8_types::continuity::CapsuleId) -> Result<Option<orch8_types::continuity::CapsuleManifest>, StorageError>;
        async fn import_capsule_instance(&self, capsule_id: orch8_types::continuity::CapsuleId, destination_runtime_id: orch8_types::continuity::RuntimeId, instance: &orch8_types::instance::TaskInstance, checkpoint: &orch8_types::checkpoint::Checkpoint) -> Result<orch8_types::ids::InstanceId, StorageError> {
            let encrypted_instance = self.encrypt_instance(instance)?;
            let mut encrypted_checkpoint = checkpoint.clone();
            if !FieldEncryptor::is_encrypted(&encrypted_checkpoint.checkpoint_data) {
                encrypted_checkpoint.checkpoint_data = self.encrypt_json_value(&encrypted_checkpoint.checkpoint_data)?;
            }
            self.inner.import_capsule_instance(capsule_id, destination_runtime_id, encrypted_instance.as_ref(), &encrypted_checkpoint).await
        }
        async fn import_capsule_instance_with_outputs(&self, capsule_id: orch8_types::continuity::CapsuleId, destination_runtime_id: orch8_types::continuity::RuntimeId, instance: &orch8_types::instance::TaskInstance, checkpoint: &orch8_types::checkpoint::Checkpoint, outputs: &[orch8_types::output::BlockOutput]) -> Result<orch8_types::ids::InstanceId, StorageError> {
            crate::restore::validate_capsule_output_import(instance, checkpoint, outputs)?;
            let encrypted_instance = self.encrypt_instance(instance)?;
            let mut encrypted_checkpoint = checkpoint.clone();
            if !FieldEncryptor::is_encrypted(&encrypted_checkpoint.checkpoint_data) {
                encrypted_checkpoint.checkpoint_data = self.encrypt_json_value(&encrypted_checkpoint.checkpoint_data)?;
            }
            let encrypted_outputs = outputs.iter().map(|output| self.encrypt_block_output(output).map(std::borrow::Cow::into_owned)).collect::<Result<Vec<_>, _>>()?;
            self.inner.import_capsule_instance_with_outputs(capsule_id, destination_runtime_id, encrypted_instance.as_ref(), &encrypted_checkpoint, &encrypted_outputs).await
        }
        async fn import_capsule_snapshot(&self, capsule_id: orch8_types::continuity::CapsuleId, destination_runtime_id: orch8_types::continuity::RuntimeId, snapshot: &crate::restore::InstanceSnapshot, checkpoint: &orch8_types::checkpoint::Checkpoint) -> Result<InstanceId, StorageError> {
            snapshot.checked_nodes()?;
            crate::restore::validate_capsule_output_import(&snapshot.instance, checkpoint, &snapshot.outputs)?;
            let sealed = self.encrypt_snapshot(snapshot).await?;
            let mut checkpoint = checkpoint.clone();
            if !FieldEncryptor::is_encrypted(&checkpoint.checkpoint_data) {
                checkpoint.checkpoint_data = self.encrypt_json_value(&checkpoint.checkpoint_data)?;
            }
            self.inner.import_capsule_snapshot(capsule_id, destination_runtime_id, &sealed, &checkpoint).await
        }
        async fn import_capsule_recovery(&self, capsule_id: orch8_types::continuity::CapsuleId, destination_runtime_id: orch8_types::continuity::RuntimeId, snapshot: &crate::restore::InstanceSnapshot, checkpoint: &orch8_types::checkpoint::Checkpoint, effects: Option<&crate::portable_effects::CapsuleEffectImport>) -> Result<InstanceId, StorageError> {
            snapshot.checked_nodes()?;
            crate::restore::validate_capsule_output_import(&snapshot.instance, checkpoint, &snapshot.outputs)?;
            let sealed = self.encrypt_snapshot(snapshot).await?;
            let mut checkpoint = checkpoint.clone();
            if !FieldEncryptor::is_encrypted(&checkpoint.checkpoint_data) {
                checkpoint.checkpoint_data = self.encrypt_json_value(&checkpoint.checkpoint_data)?;
            }
            self.inner.import_capsule_recovery(capsule_id, destination_runtime_id, &sealed, &checkpoint, effects).await
        }
        async fn prepare_local_migration_snapshot(&self, request: &crate::local_migration::LocalMigrationSnapshotRequest) -> Result<crate::local_migration::LocalMigrationSnapshotCapture,StorageError> {
            let mut captured=self.inner.prepare_local_migration_snapshot(request).await?;
            if let crate::local_migration::LocalMigrationSnapshotCapture::Ready(snapshot)=&mut captured {
                self.open_source_snapshot(&mut snapshot.source).await?;
                snapshot.record=self.decrypt_live_migration(snapshot.record.clone())?;
            }
            Ok(captured)
        }
        async fn capture_capsule_cut(&self, request: &crate::capsule_export::CapsuleCutRequest) -> Result<crate::capsule_export::CapsuleCutCapture, StorageError> {
            let mut captured = self.inner.capture_capsule_cut(request).await?;
            if let crate::capsule_export::CapsuleCutCapture::Ready(cut) = &mut captured
                && let Some(snapshot) = &mut cut.snapshot {
                    let opened=self.open_source_snapshot(snapshot).await;
                    if let Err(error) = opened {
                        self.inner.abort_preparing_capsule_cut(&request.owner.tenant_id, cut.id).await?;
                        return Err(error);
                    }
            }
            Ok(captured)
        }
        async fn seal_capsule_cut(&self, tenant: &TenantId, id: orch8_types::continuity::CapsuleId, manifest: &orch8_types::continuity::CapsuleManifest, sealed: &[u8]) -> Result<crate::capsule_export::CapsuleSourceCut, StorageError>;
        async fn abort_preparing_capsule_cut(&self, tenant: &TenantId, id: orch8_types::continuity::CapsuleId) -> Result<bool, StorageError>;
        async fn acknowledge_capsule_cut(&self, tenant: &TenantId, id: orch8_types::continuity::CapsuleId, accepted: &orch8_types::continuity::ContinuityExecution) -> Result<crate::capsule_export::CapsuleCutReceipt, StorageError>;
        async fn capsule_cut_publishable(&self, tenant: &TenantId, id: orch8_types::continuity::CapsuleId) -> Result<bool, StorageError>;
        async fn claim_retired_capsule_artifacts(&self, now: DateTime<Utc>, retry_at: DateTime<Utc>, limit: u32) -> Result<Vec<String>, StorageError>;
        async fn activate_capsule_import(&self, tenant: &TenantId, capsule: orch8_types::continuity::CapsuleId, runtime: orch8_types::continuity::RuntimeId, instance: InstanceId, now: DateTime<Utc>) -> Result<(), StorageError>;
        async fn record_external_capsule_import(&self, tenant_id: &orch8_types::ids::TenantId, capsule_id: orch8_types::continuity::CapsuleId, destination_runtime_id: orch8_types::continuity::RuntimeId, instance_id: orch8_types::ids::InstanceId, imported_at: chrono::DateTime<chrono::Utc>) -> Result<orch8_types::ids::InstanceId, StorageError>;
        async fn is_capsule_import_instance(&self, tenant_id: &orch8_types::ids::TenantId, capsule_id: orch8_types::continuity::CapsuleId, destination_runtime_id: orch8_types::continuity::RuntimeId, instance_id: orch8_types::ids::InstanceId) -> Result<bool, StorageError>;
        async fn upsert_runtime_capabilities(&self, tenant_id: &orch8_types::ids::TenantId, capabilities: &orch8_types::continuity::RuntimeCapabilities) -> Result<(), StorageError>;
        async fn list_runtime_capabilities(&self, tenant_id: &orch8_types::ids::TenantId, observed_after: chrono::DateTime<chrono::Utc>, limit: u32) -> Result<Vec<orch8_types::continuity::RuntimeCapabilities>, StorageError>;
        async fn get_runtime_capability(&self, tenant_id: &orch8_types::ids::TenantId, runtime_id: orch8_types::continuity::RuntimeId, observed_after: chrono::DateTime<chrono::Utc>) -> Result<Option<orch8_types::continuity::RuntimeCapabilities>, StorageError>;
        async fn list_runtime_capabilities_by_kind(&self, tenant_id: &orch8_types::ids::TenantId, observed_after: chrono::DateTime<chrono::Utc>, kinds: &[orch8_types::continuity::RuntimeKind], per_kind_limit: u32) -> Result<Vec<orch8_types::continuity::RuntimeCapabilities>, StorageError>;
        async fn prune_expired_runtime_capabilities(&self, expired_before: chrono::DateTime<chrono::Utc>, limit: u32) -> Result<u64, StorageError>;
        async fn create_effect_receipt(&self, receipt: &orch8_types::continuity::EffectReceipt) -> Result<(), StorageError>;
        async fn ensure_effect_receipt(&self, receipt: &orch8_types::continuity::EffectReceipt) -> Result<orch8_types::continuity::EffectReceipt, StorageError>;
        async fn ensure_effect_attempt(&self, candidate: &orch8_types::continuity::EffectReceipt, legacy_id: orch8_types::continuity::EffectId) -> Result<orch8_types::continuity::EffectReceipt, StorageError>;
        async fn find_unresolved_effect_receipt(&self, tenant_id: &orch8_types::ids::TenantId, continuity_id: orch8_types::continuity::ContinuityId, instance_id: orch8_types::ids::InstanceId, block_id: &orch8_types::ids::BlockId, attempt: u32) -> Result<Option<orch8_types::continuity::EffectReceipt>, StorageError>;
    async fn delete_effect_receipts_for_blocks_claimed(&self, tenant_id: &orch8_types::ids::TenantId, instance_id: InstanceId, block_ids: &[orch8_types::ids::BlockId], claim_token: DateTime<Utc>) -> Result<Option<u64>, StorageError>;
    async fn retire_effect_attempts_for_blocks_claimed(&self, tenant_id: &orch8_types::ids::TenantId, instance_id: InstanceId, block_ids: &[orch8_types::ids::BlockId], claim_token: DateTime<Utc>) -> Result<Option<u64>, StorageError>;
    async fn retire_composite_retry_effects(&self, tenant_id: &orch8_types::ids::TenantId, instance_id: InstanceId, block_ids: &[orch8_types::ids::BlockId], claim_token: DateTime<Utc>) -> Result<crate::ClaimedRead<Option<orch8_types::continuity::EffectReceipt>>, StorageError>;

        async fn delete_effect_receipts_for_blocks(&self, tenant_id: &orch8_types::ids::TenantId, instance_id: orch8_types::ids::InstanceId, block_ids: &[orch8_types::ids::BlockId]) -> Result<u64, StorageError>;
        async fn retire_effect_attempts_for_blocks(&self, tenant_id: &orch8_types::ids::TenantId, instance_id: orch8_types::ids::InstanceId, block_ids: &[orch8_types::ids::BlockId]) -> Result<u64, StorageError>;
        async fn get_effect_receipt(&self, tenant_id: &orch8_types::ids::TenantId, id: orch8_types::continuity::EffectId) -> Result<Option<orch8_types::continuity::EffectReceipt>, StorageError>;
        async fn cas_effect_receipt(&self, tenant_id: &orch8_types::ids::TenantId, id: orch8_types::continuity::EffectId, expected_state: orch8_types::continuity::EffectState, next: &orch8_types::continuity::EffectReceipt) -> Result<bool, StorageError>;
        async fn resolve_effect_with_provenance(&self, expected: &orch8_types::continuity::EffectReceipt, next: &orch8_types::continuity::EffectReceipt, entry: &orch8_types::continuity::ProvenanceEntry) -> Result<crate::effect_resolution::EffectResolutionCommit, StorageError>;
        async fn dispatch_effect_receipt_owned(&self, tenant_id: &orch8_types::ids::TenantId, next: &orch8_types::continuity::EffectReceipt, fence: &crate::EffectDispatchFence, at_most_once: bool) -> Result<orch8_types::continuity::EffectDispatchOutcome, StorageError>;
        async fn dispatch_effect_receipt_at_most_once(&self, tenant_id: &orch8_types::ids::TenantId, next: &orch8_types::continuity::EffectReceipt) -> Result<orch8_types::continuity::EffectDispatchOutcome, StorageError>;
        async fn list_effect_receipts(&self, tenant_id: &orch8_types::ids::TenantId, continuity_id: orch8_types::continuity::ContinuityId, limit: u32) -> Result<Vec<orch8_types::continuity::EffectReceipt>, StorageError>;
        async fn list_unknown_effect_receipts(&self, tenant_id: &orch8_types::ids::TenantId, limit: u32, after: Option<(chrono::DateTime<chrono::Utc>, orch8_types::continuity::EffectId)>) -> Result<Vec<orch8_types::continuity::EffectReceipt>, StorageError>;
        async fn collect_compensation_effects(&self, tenant_id: &orch8_types::ids::TenantId, continuity_id: orch8_types::continuity::ContinuityId) -> Result<Vec<crate::CompensationEffect>, StorageError>;
        async fn summarize_effect_receipts(&self, tenant_id: &orch8_types::ids::TenantId, continuity_id: orch8_types::continuity::ContinuityId) -> Result<crate::EffectLedgerStatus, StorageError>;
        async fn audit_effect_at_most_once(&self, tenant_id: &orch8_types::ids::TenantId, continuity_id: orch8_types::continuity::ContinuityId, kind: orch8_types::continuity::EffectKind, candidate: Option<&orch8_types::continuity::EffectReceipt>) -> Result<crate::EffectAtMostOnceAudit, StorageError>;
        async fn page_effect_receipts(&self, tenant_id: &orch8_types::ids::TenantId, continuity_id: orch8_types::continuity::ContinuityId, after: Option<&crate::EffectReceiptCursor>, limit: u32) -> Result<crate::EffectReceiptPage, StorageError>;
        async fn export_effect_attempts(&self, owner: &orch8_types::continuity::ContinuityExecution) -> Result<(Vec<orch8_types::continuity::CapsuleEffectBinding>, Vec<orch8_types::ids::BlockId>), StorageError>;
        async fn load_effect_guards(&self, tenant: &orch8_types::ids::TenantId, continuity: orch8_types::continuity::ContinuityId, sequence: orch8_types::ids::SequenceId, version: i32, kind: Option<orch8_types::continuity::EffectKind>) -> Result<Vec<orch8_types::continuity_advanced::WorkflowInvariant>, StorageError>;
        async fn append_provenance(&self, entry: &orch8_types::continuity::ProvenanceEntry) -> Result<(), StorageError>;
        async fn commit_residency_evaluation(&self, record: &orch8_types::continuity_advanced::RecordedResidencyEvaluation) -> Result<bool, StorageError>;
        async fn get_residency_evaluation(&self, tenant_id: &orch8_types::ids::TenantId, continuity_id: orch8_types::continuity::ContinuityId, evaluation_id: uuid::Uuid) -> Result<Option<orch8_types::continuity_advanced::RecordedResidencyEvaluation>, StorageError>;
        async fn list_residency_evaluations(&self, tenant_id: &orch8_types::ids::TenantId, continuity_id: orch8_types::continuity::ContinuityId, before: Option<uuid::Uuid>, limit: u32) -> Result<Vec<orch8_types::continuity_advanced::ResidencyEvaluationSummary>, StorageError>;
        async fn get_provenance_head(&self, tenant_id: &orch8_types::ids::TenantId, continuity_id: orch8_types::continuity::ContinuityId) -> Result<Option<orch8_types::continuity::ProvenanceEntry>, StorageError>;
        async fn get_provenance_entry(&self, tenant_id: &orch8_types::ids::TenantId, continuity_id: orch8_types::continuity::ContinuityId, entry_id: uuid::Uuid) -> Result<Option<orch8_types::continuity::ProvenanceEntry>, StorageError>;
        async fn list_provenance(&self, tenant_id: &orch8_types::ids::TenantId, continuity_id: orch8_types::continuity::ContinuityId, limit: u32) -> Result<Vec<orch8_types::continuity::ProvenanceEntry>, StorageError>;
        async fn commit_federation_signature(&self, record: &orch8_types::continuity_advanced::RecordedFederationSignature) -> Result<bool, StorageError>;
        async fn get_federation_signature(&self, tenant_id: &TenantId, continuity_id: orch8_types::continuity::ContinuityId, receipt_id: uuid::Uuid) -> Result<Option<orch8_types::continuity_advanced::RecordedFederationSignature>, StorageError>;
        async fn commit_federation_acceptance(&self, record: &orch8_types::continuity_advanced::RecordedFederationAcceptance, replay_until: chrono::DateTime<chrono::Utc>) -> Result<bool, StorageError>;
        async fn get_federation_acceptance(&self, tenant_id: &orch8_types::ids::TenantId, continuity_id: orch8_types::continuity::ContinuityId, receipt_id: uuid::Uuid) -> Result<Option<orch8_types::continuity_advanced::RecordedFederationAcceptance>, StorageError>;
        async fn accept_federation_message(&self, envelope: &orch8_types::continuity_advanced::FederationEnvelope, envelope_sha256: &str, accepted_at: chrono::DateTime<chrono::Utc>) -> Result<bool, StorageError>;
        async fn upsert_federation_peer(&self, peer: &orch8_types::federation::FederationPeerRecord) -> Result<(), StorageError>;
        async fn get_federation_peer(&self, tenant_id: &orch8_types::ids::TenantId, peer_id: orch8_types::continuity_advanced::FederationPeerId) -> Result<Option<orch8_types::federation::FederationPeerRecord>, StorageError>;
        async fn list_federation_peers(&self, tenant_id: &orch8_types::ids::TenantId) -> Result<Vec<orch8_types::federation::FederationPeerRecord>, StorageError>;
        async fn delete_federation_peer(&self, tenant_id: &orch8_types::ids::TenantId, peer_id: orch8_types::continuity_advanced::FederationPeerId) -> Result<bool, StorageError>;
        // Call records carry the disclosed input and the remote result: both
        // get the same at-rest protection as `context.data`.
        async fn create_federation_call(&self, call: &orch8_types::federation::FederationCall) -> Result<bool, StorageError> {
            let sealed = self.seal_federation_call(call)?;
            self.inner.create_federation_call(&sealed).await
        }
        async fn create_federation_call_claimed(&self, call: &orch8_types::federation::FederationCall, claim_token: chrono::DateTime<chrono::Utc>) -> Result<Option<bool>, StorageError> {
            let sealed = self.seal_federation_call(call)?;
            self.inner.create_federation_call_claimed(&sealed, claim_token).await
        }
        async fn get_federation_call(&self, tenant_id: &orch8_types::ids::TenantId, call_id: Uuid) -> Result<Option<orch8_types::federation::FederationCall>, StorageError> {
            match self.inner.get_federation_call(tenant_id, call_id).await? {
                Some(call) => Ok(Some(self.open_federation_call(call)?)),
                None => Ok(None),
            }
        }
        async fn list_federation_call_locators(&self, tenant_id: &orch8_types::ids::TenantId, instance_id: orch8_types::ids::InstanceId, block_id: Option<&orch8_types::ids::BlockId>, after: Option<Uuid>, limit: u32) -> Result<Vec<orch8_types::federation::FederationCallLocator>, StorageError>;
        async fn cas_federation_call(&self, expected_version: u64, next: &orch8_types::federation::FederationCall) -> Result<bool, StorageError> {
            let sealed = self.seal_federation_call(next)?;
            self.inner.cas_federation_call(expected_version, &sealed).await
        }
        async fn list_due_federation_calls(&self, now: DateTime<Utc>, limit: u32) -> Result<Vec<orch8_types::federation::FederationCall>, StorageError> {
            self.inner
                .list_due_federation_calls(now, limit)
                .await?
                .into_iter()
                .map(|call| self.open_federation_call(call))
                .collect()
        }
        async fn get_region_fence(&self) -> Result<Option<orch8_types::federation::RegionFence>, StorageError>;
        async fn advance_region_fence(&self, expected_epoch: Option<u64>, next: &orch8_types::federation::RegionFence) -> Result<bool, StorageError>;
        async fn save_incident_reproduction(&self, reproduction: &orch8_types::dlq::DlqIncidentReproduction) -> Result<(), StorageError>;
        async fn list_incident_reproductions(&self, tenant_id: &orch8_types::ids::TenantId, fingerprint: &str, limit: u32) -> Result<Vec<orch8_types::dlq::DlqIncidentReproduction>, StorageError>;
        async fn list_incident_reproductions_after(&self, tenant_id: &orch8_types::ids::TenantId, fingerprint: &str, after: orch8_types::continuity_advanced::IncidentCaseId, limit: u32) -> Result<Vec<orch8_types::dlq::DlqIncidentReproduction>, StorageError>;
        async fn get_incident_reproduction(&self, tenant_id: &orch8_types::ids::TenantId, fingerprint: &str, id: orch8_types::continuity_advanced::IncidentCaseId) -> Result<Option<orch8_types::dlq::DlqIncidentReproduction>, StorageError>;
        async fn create_continuation_grant(&self, grant: &orch8_types::continuity::ContinuationGrant) -> Result<(), StorageError>;
        async fn get_continuation_grant(&self, tenant_id: &orch8_types::ids::TenantId, id: orch8_types::continuity::ContinuationGrantId) -> Result<Option<orch8_types::continuity::ContinuationGrant>, StorageError>;
        async fn consume_continuation_grant(&self, tenant_id: &orch8_types::ids::TenantId, id: orch8_types::continuity::ContinuationGrantId, nonce_sha256: &str, now: chrono::DateTime<chrono::Utc>) -> Result<bool, StorageError>;
        async fn cas_continuation_grant_state(&self, tenant_id: &orch8_types::ids::TenantId, id: orch8_types::continuity::ContinuationGrantId, expected: orch8_types::continuity::ContinuationGrantState, next: &orch8_types::continuity::ContinuationGrant) -> Result<bool, StorageError>;
        async fn save_placement_decision(&self, decision: &orch8_types::continuity::PlacementDecision) -> Result<(), StorageError>;
        async fn get_placement_decision(&self, tenant_id: &orch8_types::ids::TenantId, id: orch8_types::continuity::PlacementDecisionId) -> Result<Option<orch8_types::continuity::PlacementDecision>, StorageError>;
        async fn create_continuity_stream(&self, stream: &orch8_types::continuity::ContinuityStream) -> Result<(), StorageError>;
        async fn get_continuity_stream(&self, tenant_id: &orch8_types::ids::TenantId, stream_id: orch8_types::continuity::StreamId) -> Result<Option<orch8_types::continuity::ContinuityStream>, StorageError>;
        async fn append_stream_frame(&self, frame: &orch8_types::continuity::StreamFrame) -> Result<bool, StorageError>;
        async fn list_stream_frames(&self, tenant_id: &orch8_types::ids::TenantId, stream_id: orch8_types::continuity::StreamId, after_sequence: Option<u64>, now: chrono::DateTime<chrono::Utc>, limit: u32) -> Result<Vec<orch8_types::continuity::StreamFrame>, StorageError>;
        async fn retract_stream_frames(&self, tenant_id: &orch8_types::ids::TenantId, stream_id: orch8_types::continuity::StreamId, epoch: orch8_types::continuity::ExecutionEpoch, after_sequence: u64) -> Result<u64, StorageError>;
        async fn stage_migration_chunk(&self, tenant: &TenantId, digest: &str, index: u32, payload: &[u8]) -> Result<bool, StorageError> {
            let sealed = self.encryptor.encrypt_bytes(payload).map_err(|error| StorageError::Encryption(error.to_string()))?;
            self.inner.stage_migration_chunk(tenant, digest, index, &sealed).await
        }
        async fn read_migration_chunk(&self, tenant: &TenantId, digest: &str, index: u32) -> Result<Option<Vec<u8>>, StorageError> {
            self.inner.read_migration_chunk(tenant, digest, index).await?.map(|sealed| {
                self.encryptor.decrypt_bytes(&sealed).map_err(|error| StorageError::Encryption(error.to_string()))
            }).transpose()
        }
        async fn clear_migration_chunks(&self, tenant: &TenantId, digest: &str) -> Result<(), StorageError>;
        async fn complete_migration_upload(&self, receipt: &orch8_types::migration::StagedMigrationImportReceipt) -> Result<(), StorageError>;
        async fn get_migration_upload_receipt(&self, tenant: &TenantId, digest: &str) -> Result<Option<orch8_types::migration::StagedMigrationImportReceipt>, StorageError>;
        async fn save_live_migration(&self, record: &orch8_types::continuity_advanced::LiveMigrationRecord) -> Result<(), StorageError> {
            let encrypted = self.encrypt_live_migration(record)?;
            self.inner.save_live_migration(&encrypted).await
        }
        async fn get_live_migration(&self, tenant_id: &orch8_types::ids::TenantId, id: orch8_types::continuity_advanced::MigrationPlanId) -> Result<Option<orch8_types::continuity_advanced::LiveMigrationRecord>, StorageError> {
            self.inner
                .get_live_migration(tenant_id, id)
                .await?
                .map(|record| self.decrypt_live_migration(record))
                .transpose()
        }
        async fn list_live_migrations(&self, tenant_id: &TenantId, continuity_id: orch8_types::continuity::ContinuityId, before: Option<orch8_types::continuity_advanced::MigrationPlanId>, limit: u32) -> Result<Vec<orch8_types::continuity_advanced::LiveMigrationSummary>, StorageError>;
        async fn cas_live_migration(&self, tenant_id: &orch8_types::ids::TenantId, expected: &orch8_types::continuity_advanced::LiveMigrationRecord, next: &orch8_types::continuity_advanced::LiveMigrationRecord) -> Result<bool, StorageError> {
            let encrypted_expected = self.encrypt_live_migration(expected)?;
            let encrypted_next = self.encrypt_live_migration(next)?;
            self.inner
                .cas_live_migration(tenant_id, &encrypted_expected, &encrypted_next)
                .await
        }
        async fn commit_live_migration_transition(&self, transition: crate::LiveMigrationTransition<'_>) -> Result<bool, StorageError> {
            let encrypted_expected = self.encrypt_live_migration(transition.expected_record)?;
            let encrypted_next = self.encrypt_live_migration(transition.next_record)?;
            let encrypted_context = self.encrypt_context(transition.checkpoint.instance_id, transition.next_context)?;
            let mut encrypted_checkpoint = transition.checkpoint.clone();
            encrypted_checkpoint.checkpoint_data =
                self.encrypt_json_value(&transition.checkpoint.checkpoint_data)?;
            self.inner
                .commit_live_migration_transition(crate::LiveMigrationTransition {
                    tenant_id: transition.tenant_id,
                    expected_record: &encrypted_expected,
                    next_record: &encrypted_next,
                    expected_execution: transition.expected_execution,
                    next_execution: transition.next_execution,
                    expected_instance_state: transition.expected_instance_state,
                    expected_instance_updated_at: transition.expected_instance_updated_at,
                    expected_checkpoint_id: transition.expected_checkpoint_id,
                    expected_source_fingerprint: transition.expected_source_fingerprint,
                    expected_target_sequence: transition.expected_target_sequence,
                    next_instance_state: transition.next_instance_state,
                    next_fire_at: transition.next_fire_at,
                    next_sequence_id: transition.next_sequence_id,
                    next_context: encrypted_context.as_ref(),
                    checkpoint: &encrypted_checkpoint,
                    forbid_effects_epoch: transition.forbid_effects_epoch,
                })
                .await
        }
        async fn begin_compensation_run(&self, start: crate::CompensationStart<'_>) -> Result<bool, StorageError> {
            let encrypted = self.encrypt_compensation_run(start.run)?;
            self.inner.begin_compensation_run(crate::CompensationStart { run: &encrypted, ..start }).await
        }
        async fn create_compensation_run(&self, run: &orch8_types::continuity_advanced::CompensationRunRecord) -> Result<bool, StorageError> {
            let encrypted = self.encrypt_compensation_run(run)?;
            self.inner.create_compensation_run(&encrypted).await
        }
        async fn get_active_compensation_run(&self, tenant_id: &orch8_types::ids::TenantId, continuity_id: orch8_types::continuity::ContinuityId) -> Result<Option<orch8_types::continuity_advanced::CompensationRunRecord>, StorageError> {
            self.inner.get_active_compensation_run(tenant_id, continuity_id).await?
                .map(|run| self.decrypt_compensation_run(run)).transpose()
        }
        async fn get_compensation_run(&self, tenant_id: &orch8_types::ids::TenantId, id: orch8_types::continuity_advanced::CompensationRunId) -> Result<Option<orch8_types::continuity_advanced::CompensationRunRecord>, StorageError> {
            self.inner
                .get_compensation_run(tenant_id, id)
                .await?
                .map(|run| self.decrypt_compensation_run(run))
                .transpose()
        }
        async fn cas_compensation_run(&self, tenant_id: &orch8_types::ids::TenantId, expected_version: u64, next: &orch8_types::continuity_advanced::CompensationRunRecord) -> Result<bool, StorageError> {
            let encrypted = self.encrypt_compensation_run(next)?;
            self.inner
                .cas_compensation_run(tenant_id, expected_version, &encrypted)
                .await
        }
    }
}

#[async_trait]
impl crate::InvariantStore for EncryptingStorage {
    async fn create_workflow_invariant(
        &self,
        invariant: &orch8_types::continuity_advanced::WorkflowInvariant,
    ) -> Result<(), StorageError> {
        self.inner.create_workflow_invariant(invariant).await
    }

    async fn list_effect_commit_guards(
        &self,
        tenant_id: &TenantId,
        sequence_id: orch8_types::ids::SequenceId,
        sequence_version: i32,
        kind: orch8_types::continuity::EffectKind,
        limit: u32,
    ) -> Result<Vec<orch8_types::continuity_advanced::WorkflowInvariant>, StorageError> {
        self.inner
            .list_effect_commit_guards(tenant_id, sequence_id, sequence_version, kind, limit)
            .await
    }

    async fn list_workflow_invariants(
        &self,
        tenant_id: &orch8_types::ids::TenantId,
        sequence_id: orch8_types::ids::SequenceId,
        sequence_version: i32,
        limit: u32,
    ) -> Result<Vec<orch8_types::continuity_advanced::WorkflowInvariant>, StorageError> {
        self.inner
            .list_workflow_invariants(tenant_id, sequence_id, sequence_version, limit)
            .await
    }

    async fn get_enabled_workflow_invariant(
        &self,
        tenant_id: &orch8_types::ids::TenantId,
        sequence_id: orch8_types::ids::SequenceId,
        sequence_version: i32,
        id: orch8_types::continuity_advanced::InvariantId,
    ) -> Result<Option<orch8_types::continuity_advanced::WorkflowInvariant>, StorageError> {
        self.inner
            .get_enabled_workflow_invariant(tenant_id, sequence_id, sequence_version, id)
            .await
    }

    async fn append_invariant_result(
        &self,
        tenant_id: &orch8_types::ids::TenantId,
        result: &orch8_types::continuity_advanced::InvariantResult,
    ) -> Result<bool, StorageError> {
        self.inner.append_invariant_result(tenant_id, result).await
    }

    async fn list_invariant_results(
        &self,
        tenant_id: &orch8_types::ids::TenantId,
        continuity_id: orch8_types::continuity::ContinuityId,
        limit: u32,
    ) -> Result<Vec<orch8_types::continuity_advanced::InvariantResult>, StorageError> {
        self.inner
            .list_invariant_results(tenant_id, continuity_id, limit)
            .await
    }

    async fn get_invariant_result(
        &self,
        tenant_id: &orch8_types::ids::TenantId,
        continuity_id: orch8_types::continuity::ContinuityId,
        id: orch8_types::continuity_advanced::InvariantResultId,
    ) -> Result<Option<orch8_types::continuity_advanced::InvariantResult>, StorageError> {
        self.inner
            .get_invariant_result(tenant_id, continuity_id, id)
            .await
    }

    async fn save_what_if_run(
        &self,
        run: &orch8_types::continuity_advanced::WhatIfRunRecord,
    ) -> Result<(), StorageError> {
        let encrypted = self.encrypt_what_if_run(run)?;
        self.inner.save_what_if_run(&encrypted).await
    }

    async fn list_what_if_runs(
        &self,
        tenant_id: &orch8_types::ids::TenantId,
        continuity_id: orch8_types::continuity::ContinuityId,
        limit: u32,
    ) -> Result<Vec<orch8_types::continuity_advanced::WhatIfRunRecord>, StorageError> {
        self.inner
            .list_what_if_runs(tenant_id, continuity_id, limit)
            .await?
            .into_iter()
            .map(|run| self.decrypt_what_if_run(run))
            .collect()
    }
}

passthrough_impl! {
    impl crate::EvaluationStore for EncryptingStorage {
        async fn append_evaluation_score(&self, score: &orch8_types::continuity_advanced::EvaluationScore) -> Result<bool, StorageError>;
        async fn list_evaluation_scores(&self, tenant_id: &orch8_types::ids::TenantId, continuity_id: orch8_types::continuity::ContinuityId, limit: u32) -> Result<Vec<orch8_types::continuity_advanced::EvaluationScore>, StorageError>;
    }
}

passthrough_impl! {
    impl crate::AttentionStore for EncryptingStorage {
        async fn create_attention_task(&self, task: &orch8_types::continuity_advanced::AttentionTask) -> Result<(), StorageError>;
        async fn get_attention_task(&self, tenant_id: &orch8_types::ids::TenantId, id: orch8_types::continuity_advanced::AttentionTaskId) -> Result<Option<orch8_types::continuity_advanced::AttentionTask>, StorageError>;
        async fn list_attention_tasks(&self, tenant_id: &orch8_types::ids::TenantId, state: orch8_types::continuity_advanced::AttentionState, after: Option<(DateTime<Utc>, orch8_types::continuity_advanced::AttentionTaskId)>, limit: u32) -> Result<Vec<orch8_types::continuity_advanced::AttentionTask>, StorageError>;
        async fn claim_attention_task(&self, tenant_id: &orch8_types::ids::TenantId, expected: &orch8_types::continuity_advanced::AttentionTask, assigned: &orch8_types::continuity_advanced::AttentionTask, now: chrono::DateTime<chrono::Utc>) -> Result<bool, StorageError>;
        async fn reassign_expired_attention_task(&self, expected: &orch8_types::continuity_advanced::AttentionTask, assigned: &orch8_types::continuity_advanced::AttentionTask, now: chrono::DateTime<chrono::Utc>) -> Result<bool, StorageError>;
        async fn decide_attention_task(&self, expected: &orch8_types::continuity_advanced::AttentionTask, decided: &orch8_types::continuity_advanced::AttentionTask, now: chrono::DateTime<chrono::Utc>) -> Result<bool, StorageError>;
        async fn reserve_budget(&self, reservation: &orch8_types::continuity_advanced::BudgetReservation, budget: &orch8_types::instance::Budget) -> Result<bool, StorageError>;
        async fn get_budget_reservation(&self, tenant_id: &orch8_types::ids::TenantId, id: orch8_types::continuity_advanced::BudgetReservationId) -> Result<Option<orch8_types::continuity_advanced::BudgetReservation>, StorageError>;
        async fn list_budget_reservations(&self, tenant_id: &orch8_types::ids::TenantId, continuity_id: orch8_types::continuity::ContinuityId, limit: u32) -> Result<Vec<orch8_types::continuity_advanced::BudgetReservation>, StorageError>;
        async fn settle_budget_reservation(&self, reservation: &orch8_types::continuity_advanced::BudgetReservation) -> Result<bool, StorageError>;
    }
}

// ============================================================================
// AiStore -- prompt registry / budgets pass through; the LLM response cache
// holds model outputs (same data class as `context.data`), so `response` and
// `embedding` are sealed, bound via AAD to their `(tenant_id, cache_key)` row.
// ============================================================================

impl EncryptingStorage {
    fn llm_cache_aad(tenant_id: &str, cache_key: &str) -> Vec<u8> {
        let mut aad = b"orch8.llm_cache".to_vec();
        aad.push(0);
        aad.extend_from_slice(tenant_id.as_bytes());
        aad.push(0);
        aad.extend_from_slice(cache_key.as_bytes());
        aad
    }

    fn seal_llm_cache_entry(
        &self,
        entry: &orch8_types::ai::LlmCacheEntry,
    ) -> Result<orch8_types::ai::LlmCacheEntry, StorageError> {
        let aad = Self::llm_cache_aad(&entry.tenant_id, &entry.cache_key);
        let seal = |v: &serde_json::Value| {
            self.encryptor
                .encrypt_value_with_aad(v, &aad)
                .map_err(|e| StorageError::Encryption(e.to_string()))
        };
        let mut sealed = entry.clone();
        sealed.response = seal(&entry.response)?;
        sealed.embedding = entry.embedding.as_ref().map(seal).transpose()?;
        Ok(sealed)
    }

    fn open_llm_cache_entry(
        &self,
        mut entry: orch8_types::ai::LlmCacheEntry,
    ) -> Result<orch8_types::ai::LlmCacheEntry, StorageError> {
        let aad = Self::llm_cache_aad(&entry.tenant_id, &entry.cache_key);
        let open = |v: &serde_json::Value| {
            if FieldEncryptor::is_encrypted(v) {
                self.encryptor
                    .decrypt_value_with_aad(v, &aad)
                    .map_err(|e| StorageError::Encryption(e.to_string()))
            } else {
                // Written before encryption was enabled.
                Ok(v.clone())
            }
        };
        entry.response = open(&entry.response)?;
        entry.embedding = entry.embedding.as_ref().map(open).transpose()?;
        Ok(entry)
    }
}

passthrough_impl! {
    impl crate::AiStore for EncryptingStorage {
        async fn insert_prompt_version(&self, prompt: &orch8_types::ai::PromptTemplate) -> Result<(), StorageError>;
        async fn get_prompt_version(&self, tenant_id: &str, name: &str, version: i32) -> Result<Option<orch8_types::ai::PromptTemplate>, StorageError>;
        async fn get_latest_prompt_version(&self, tenant_id: &str, name: &str) -> Result<Option<orch8_types::ai::PromptTemplate>, StorageError>;
        async fn list_prompt_versions(&self, tenant_id: &str, name: Option<&str>, limit: u32) -> Result<Vec<orch8_types::ai::PromptTemplate>, StorageError>;
        async fn upsert_prompt_label(&self, label: &orch8_types::ai::PromptLabel) -> Result<(), StorageError>;
        async fn get_prompt_label(&self, tenant_id: &str, name: &str, label: &str) -> Result<Option<orch8_types::ai::PromptLabel>, StorageError>;
        async fn list_prompt_labels(&self, tenant_id: &str, name: Option<&str>) -> Result<Vec<orch8_types::ai::PromptLabel>, StorageError>;
        async fn delete_prompt_label(&self, tenant_id: &str, name: &str, label: &str) -> Result<bool, StorageError>;
        async fn get_llm_cache_entry(&self, tenant_id: &str, cache_key: &str, now: DateTime<Utc>) -> Result<Option<orch8_types::ai::LlmCacheEntry>, StorageError> {
            match self.inner.get_llm_cache_entry(tenant_id, cache_key, now).await? {
                Some(entry) => Ok(Some(self.open_llm_cache_entry(entry)?)),
                None => Ok(None),
            }
        }
        async fn put_llm_cache_entry(&self, entry: &orch8_types::ai::LlmCacheEntry) -> Result<(), StorageError> {
            let sealed = self.seal_llm_cache_entry(entry)?;
            self.inner.put_llm_cache_entry(&sealed).await
        }
        async fn list_llm_cache_partition(&self, tenant_id: &str, partition_key: &str, now: DateTime<Utc>, limit: u32) -> Result<Vec<orch8_types::ai::LlmCacheEntry>, StorageError> {
            self.inner
                .list_llm_cache_partition(tenant_id, partition_key, now, limit)
                .await?
                .into_iter()
                .map(|entry| self.open_llm_cache_entry(entry))
                .collect()
        }
        async fn purge_llm_cache(&self, tenant_id: &str) -> Result<u64, StorageError>;
        async fn delete_expired_llm_cache(&self, now: DateTime<Utc>, limit: u32) -> Result<u64, StorageError>;
        async fn upsert_tenant_budget(&self, budget: &orch8_types::ai::TenantBudget) -> Result<(), StorageError>;
        async fn list_tenant_budgets(&self, tenant_id: &str) -> Result<Vec<orch8_types::ai::TenantBudget>, StorageError>;
        async fn delete_tenant_budget(&self, tenant_id: &str, id: Uuid) -> Result<bool, StorageError>;
        async fn record_budget_alert(&self, alert: &orch8_types::ai::BudgetAlert) -> Result<bool, StorageError>;
        async fn list_budget_alerts(&self, tenant_id: &str, limit: u32) -> Result<Vec<orch8_types::ai::BudgetAlert>, StorageError>;
    }
}

passthrough_impl! {
    impl crate::TenancyStore for EncryptingStorage {
        // Encrypt like every other instance-create path before delegating to
        // the inner backend's atomic admission transaction.
        async fn create_sub_tenant_instances_admitted(&self, instances: &[TaskInstance], max_active_instances: u64, now: DateTime<Utc>) -> Result<u64, StorageError> {
            let encrypted: Vec<TaskInstance> = instances
                .iter()
                .map(|i| self.encrypt_instance(i).map(Cow::into_owned))
                .collect::<Result<_, _>>()?;
            self.inner
                .create_sub_tenant_instances_admitted(&encrypted, max_active_instances, now)
                .await
        }
        async fn get_sub_tenant_limits(&self, tenant_id: &orch8_types::ids::TenantId, sub_tenant: &str) -> Result<Option<orch8_types::sub_tenant::SubTenantLimits>, StorageError>;
        async fn put_sub_tenant_limits(&self, tenant_id: &orch8_types::ids::TenantId, sub_tenant: &str, limits: &orch8_types::sub_tenant::SubTenantLimits) -> Result<(), StorageError>;
        async fn sub_tenant_usage(&self, tenant_id: &orch8_types::ids::TenantId, from: DateTime<Utc>, to: DateTime<Utc>) -> Result<Vec<orch8_types::sub_tenant::SubTenantUsage>, StorageError>;
        async fn count_active_sub_tenants(&self, since: DateTime<Utc>) -> Result<u64, StorageError>;
        async fn ensure_sub_tenant_limits(&self, tenant_id: &orch8_types::ids::TenantId, sub_tenant: &str, limits: &orch8_types::sub_tenant::SubTenantLimits) -> Result<bool, StorageError>;
        async fn set_sub_tenant_suspended(&self, tenant_id: &orch8_types::ids::TenantId, sub_tenant: &str, suspended: bool) -> Result<(), StorageError>;
        async fn revoke_embed_token(&self, tenant_id: &orch8_types::ids::TenantId, jti: Uuid, expires_at: DateTime<Utc>) -> Result<(), StorageError>;
        async fn embed_access_revoked(&self, tenant_id: &orch8_types::ids::TenantId, sub_tenant: &str, jti: Uuid) -> Result<bool, StorageError>;
        async fn get_embed_theme(&self, tenant_id: &orch8_types::ids::TenantId) -> Result<Option<orch8_types::sub_tenant::EmbedTheme>, StorageError>;
        async fn put_embed_theme(&self, tenant_id: &orch8_types::ids::TenantId, theme: &orch8_types::sub_tenant::EmbedTheme) -> Result<(), StorageError>;
        async fn set_release_target(&self, release_id: Uuid, target: Option<&orch8_types::release::ReleaseTarget>) -> Result<bool, StorageError>;
    }
}

// ============================================================================
// Sub-trait 2: InstanceStore -- encryption on create/get/update context paths
// ============================================================================

passthrough_impl! {
    impl crate::InstanceStore for EncryptingStorage {
    async fn restore_instance_snapshot(&self, snapshot: &crate::restore::InstanceSnapshot) -> Result<bool, StorageError> {
        snapshot.checked_nodes()?;
        self.inner.restore_instance_snapshot(&self.encrypt_snapshot(snapshot).await?).await
    }
    async fn restore_instance_snapshot_with_history(
        &self,
        snapshot: &crate::restore::InstanceSnapshot,
        history: &crate::restore::InstanceHistory,
    ) -> Result<bool, StorageError> {
        snapshot.checked_nodes()?;
        history.validate(&snapshot.instance)?;
        let mut history = history.clone();
        for checkpoint in &mut history.checkpoints {
            if !FieldEncryptor::is_encrypted(&checkpoint.checkpoint_data) {
                checkpoint.checkpoint_data = self.encrypt_json_value(&checkpoint.checkpoint_data)?;
            }
        }
        for signal in &mut history.signals {
            *signal = self.encrypt_signal(signal)?.into_owned();
        }
        for entry in &mut history.state {
            if !self.is_sealed_value(&entry.value) {
                entry.value = self.encrypt_json_value(&entry.value)?;
            }
        }
        self.inner
            .restore_instance_snapshot_with_history(&self.encrypt_snapshot(snapshot).await?, &history)
            .await
    }

    async fn create_instance(&self, instance: &TaskInstance) -> Result<(), StorageError> {
        let encrypted = self.encrypt_instance(instance)?;
        self.inner.create_instance(encrypted.as_ref()).await
    }
    async fn read_only_history_migration(&self, instance: InstanceId) -> Result<Option<Uuid>, StorageError>;

    async fn create_child_instance_claimed(
        &self,
        parent_id: InstanceId,
        child: &TaskInstance,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        let encrypted = self.encrypt_instance(child)?;
        self.inner.create_child_instance_claimed(parent_id, encrypted.as_ref(), claim_token).await
    }

    async fn adopt_child_instance_claimed(
        &self,
        parent_id: InstanceId,
        child_id: InstanceId,
        expected_activation: &str,
        activation: &str,
        claim_token: DateTime<Utc>,
    ) -> Result<Option<crate::ChildAdoption>, StorageError> {
        let mut result = self.inner.adopt_child_instance_claimed(
            parent_id, child_id, expected_activation, activation, claim_token,
        ).await?;
        if let Some(crate::ChildAdoption::Adopted(child)) = &mut result {
            self.decrypt_instance(child)?;
        }
        Ok(result)
    }

    async fn create_instances_batch(
        &self,
        instances: &[TaskInstance],
    ) -> Result<u64, StorageError> {
        if instances
            .iter()
            .all(|i| self.is_sealed_context(i.id, &i.context.data))
        {
            return self.inner.create_instances_batch(instances).await;
        }
        let encrypted: Vec<TaskInstance> = instances
            .iter()
            .map(|i| self.encrypt_instance(i).map(Cow::into_owned))
            .collect::<Result<_, _>>()?;
        self.inner.create_instances_batch(&encrypted).await
    }

    // The trait's default `*_admitted` bodies are a racy count-then-insert;
    // delegate to the inner backend's atomic (transaction + tenant lock)
    // implementation instead, encrypting first like the plain create paths.
    async fn create_instance_admitted(
        &self,
        instance: &TaskInstance,
        max_active_instances: u64,
    ) -> Result<(), StorageError> {
        let encrypted = self.encrypt_instance(instance)?;
        self.inner
            .create_instance_admitted(encrypted.as_ref(), max_active_instances)
            .await
    }

    async fn create_instances_batch_admitted(
        &self,
        instances: &[TaskInstance],
        limits: &std::collections::HashMap<orch8_types::ids::TenantId, u64>,
    ) -> Result<u64, StorageError> {
        let encrypted: Vec<TaskInstance> = instances
            .iter()
            .map(|i| self.encrypt_instance(i).map(Cow::into_owned))
            .collect::<Result<_, _>>()?;
        self.inner
            .create_instances_batch_admitted(&encrypted, limits)
            .await
    }

    async fn get_instance_for_caller(&self, caller: InstanceId, tenant: &TenantId, target: InstanceId) -> Result<Option<TaskInstance>, StorageError> {
        let mut instance = self.inner.get_instance_for_caller(caller, tenant, target).await?;
        if let Some(ref mut instance) = instance { self.decrypt_instance(instance)?; }
        Ok(instance)
    }

    async fn get_mobile_instance(&self, access: &crate::MobileInstanceAccess, id: InstanceId) -> Result<Option<TaskInstance>, StorageError> {
        let mut instance = self.inner.get_mobile_instance(access, id).await?;
        if let Some(ref mut instance) = instance { self.decrypt_instance(instance)?; }
        Ok(instance)
    }
    async fn cancel_mobile_instance(&self, access: &crate::MobileInstanceAccess, id: InstanceId) -> Result<Option<orch8_types::instance::InstanceState>, StorageError> {
        self.inner.cancel_mobile_instance(access,id).await
    }

    async fn complete_mobile_step(&self, access: &crate::MobileInstanceAccess, expected_updated_at: DateTime<Utc>, context: &ExecutionContext, signal: &orch8_types::signal::Signal) -> Result<bool, StorageError> {
        let context = self.encrypt_context(signal.instance_id, context)?;
        let signal = self.encrypt_signal(signal)?;
        self.inner.complete_mobile_step(access, expected_updated_at, context.as_ref(), signal.as_ref()).await
    }

    async fn get_instance(&self, id: InstanceId) -> Result<Option<TaskInstance>, StorageError> {
        let mut inst = self.inner.get_instance(id).await?;
        if let Some(ref mut i) = inst {
            self.decrypt_instance(i)?;
        }
        Ok(inst)
    }

    async fn claim_due_instances(
        &self,
        now: DateTime<Utc>,
        limit: u32,
        max_per_tenant: u32,
    ) -> Result<Vec<TaskInstance>, StorageError> {
        // The inner claim has already flipped every row to `running`, so one
        // undecryptable row must not fail the whole batch: that would strand
        // every other claimed instance in `running` until the reaper, and the
        // bad row would be re-claimed (and fail the batch again) every tick.
        // Decrypt per row; release a failing row back to `scheduled` with a
        // backoff instead of failing it, since the usual cause (a missing
        // rotation key) is an operator fix that should not destroy work.
        const UNDECRYPTABLE_RETRY_SECS: i64 = 300;
        let claimed = self
            .inner
            .claim_due_instances(now, limit, max_per_tenant)
            .await?;
        let mut instances = Vec::with_capacity(claimed.len());
        for mut instance in claimed {
            match self.decrypt_instance(&mut instance) {
                Ok(()) => instances.push(instance),
                Err(error) => {
                    tracing::error!(
                        instance_id = %instance.id,
                        tenant_id = %instance.tenant_id,
                        %error,
                        "claimed instance context failed to decrypt; releasing it"
                    );
                    let retry_at = now + chrono::Duration::seconds(UNDECRYPTABLE_RETRY_SECS);
                    if let Err(release_error) = self
                        .inner
                        .conditional_update_instance_state(
                            instance.id,
                            orch8_types::instance::InstanceState::Running,
                            orch8_types::instance::InstanceState::Scheduled,
                            Some(retry_at),
                        )
                        .await
                    {
                        tracing::error!(
                            instance_id = %instance.id,
                            error = %release_error,
                            "failed to release undecryptable claimed instance"
                        );
                    }
                }
            }
        }
        Ok(instances)
    }

    async fn has_due_higher_priority(
        &self,
        now: DateTime<Utc>,
        priority: orch8_types::instance::Priority,
    ) -> Result<bool, StorageError> {
        self.inner.has_due_higher_priority(now, priority).await
    }

    async fn update_instance_context(
        &self,
        id: InstanceId,
        context: &orch8_types::context::ExecutionContext,
    ) -> Result<(), StorageError> {
        let encrypted = self.encrypt_context(id, context)?;
        self.inner
            .update_instance_context(id, encrypted.as_ref())
            .await
    }

    async fn update_instance_context_cas_claimed(&self, id: InstanceId, context: &orch8_types::context::ExecutionContext, expected_updated_at: DateTime<Utc>, claim_token: DateTime<Utc>) -> Result<Option<bool>, StorageError> {
        let encrypted = self.encrypt_context(id, context)?;
        self.inner.update_instance_context_cas_claimed(id, encrypted.as_ref(), expected_updated_at, claim_token).await
    }
    async fn merge_context_data_claimed(&self, id: InstanceId, key: &str, value: &serde_json::Value, claim_token: DateTime<Utc>) -> Result<bool, StorageError> {
        self.merge_context_with_claim(id, key, value, Some(claim_token)).await
    }

    async fn update_instance_context_cas(
        &self,
        id: InstanceId,
        context: &orch8_types::context::ExecutionContext,
        expected_updated_at: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        let encrypted = self.encrypt_context(id, context)?;
        self.inner
            .update_instance_context_cas(id, encrypted.as_ref(), expected_updated_at)
            .await
    }

    async fn merge_context_data(
        &self,
        id: InstanceId,
        key: &str,
        value: &serde_json::Value,
    ) -> Result<(), StorageError> { self.merge_context_with_claim(id, key, value, None).await.map(|_| ()) }

    // Metadata is never encrypted (only `context.data` is) — pure pass-through.
    async fn merge_instance_metadata_claimed(&self, id: InstanceId, patch: &serde_json::Value, claim_token: DateTime<Utc>) -> Result<bool, StorageError>;

    async fn merge_instance_metadata(&self, id: InstanceId, patch: &serde_json::Value) -> Result<(), StorageError>;

    async fn list_instances(
        &self,
        filter: &orch8_types::filter::InstanceFilter,
        pagination: &orch8_types::filter::Pagination,
    ) -> Result<Vec<TaskInstance>, StorageError> {
        let mut instances = self.inner.list_instances(filter, pagination).await?;
        self.decrypt_instances(&mut instances)?;
        Ok(instances)
    }

    async fn list_instances_keyset(
        &self,
        filter: &orch8_types::filter::InstanceFilter,
        before: Option<InstanceId>,
        limit: u32,
    ) -> Result<Vec<TaskInstance>, StorageError> {
        let mut instances = self
            .inner
            .list_instances_keyset(filter, before, limit)
            .await?;
        self.decrypt_instances(&mut instances)?;
        Ok(instances)
    }

    async fn list_waiting_with_trees(
        &self,
        filter: &orch8_types::filter::InstanceFilter,
        pagination: &orch8_types::filter::Pagination,
    ) -> Result<Vec<(TaskInstance, Vec<orch8_types::execution::ExecutionNode>)>, StorageError> {
        let mut pairs = self
            .inner
            .list_waiting_with_trees(filter, pagination)
            .await?;
        for (inst, _) in &mut pairs {
            self.decrypt_instance(inst)?;
        }
        Ok(pairs)
    }

    async fn find_by_idempotency_key(
        &self,
        tenant_id: &orch8_types::ids::TenantId,
        idempotency_key: &str,
    ) -> Result<Option<TaskInstance>, StorageError> {
        let mut inst = self
            .inner
            .find_by_idempotency_key(tenant_id, idempotency_key)
            .await?;
        if let Some(ref mut i) = inst {
            self.decrypt_instance(i)?;
        }
        Ok(inst)
    }

    async fn get_child_instances(
        &self,
        parent_instance_id: InstanceId,
    ) -> Result<Vec<TaskInstance>, StorageError> {
        let mut instances = self.inner.get_child_instances(parent_instance_id).await?;
        self.decrypt_instances(&mut instances)?;
        Ok(instances)
    }

    async fn get_child_for_activation(
        &self, parent_instance_id: InstanceId, block_id: &str, activation: &str,
    ) -> Result<Option<TaskInstance>, StorageError> {
        let mut child = self.inner.get_child_for_activation(parent_instance_id, block_id, activation).await?;
        if let Some(ref mut child) = child { self.decrypt_instance(child)?; }
        Ok(child)
    }

    async fn get_child_for_adoption(
        &self, parent_instance_id: InstanceId, block_id: &str, activation_suffix: &str,
    ) -> Result<Option<TaskInstance>, StorageError> {
        let mut child = self.inner.get_child_for_adoption(parent_instance_id, block_id, activation_suffix).await?;
        if let Some(ref mut child) = child { self.decrypt_instance(child)?; }
        Ok(child)
    }

    // Select externalized fields before sealing the remaining context.
    // Publish the sealed context and payload rows in one backend transaction.
    async fn create_instance_externalized(
        &self,
        instance: &TaskInstance,
        threshold_bytes: u32,
    ) -> Result<(), StorageError> {
        let prepared = self.prepare_externalized_instance(instance, threshold_bytes).await?;
        if prepared.payloads.is_empty() {
            self.inner.create_instance(&prepared.instance).await?;
        } else {
            self.inner.create_prepared_instances(&[prepared]).await?;
        }
        Ok(())
    }

    async fn create_instances_batch_externalized(
        &self,
        instances: &[TaskInstance],
        threshold_bytes: u32,
    ) -> Result<u64, StorageError> {
        let mut prepared = Vec::with_capacity(instances.len());
        for instance in instances {
            prepared.push(self.prepare_externalized_instance(instance, threshold_bytes).await?);
        }
        if prepared.iter().all(|entry| entry.payloads.is_empty()) {
            let instances: Vec<_> = prepared.into_iter().map(|entry| entry.instance).collect();
            return self.inner.create_instances_batch(&instances).await;
        }
        self.inner.create_prepared_instances(&prepared).await
    }

    async fn update_instance_context_externalized(
        &self,
        id: InstanceId,
        context: &orch8_types::context::ExecutionContext,
        threshold_bytes: u32,
    ) -> Result<(), StorageError> {
        let mut context = context.clone();
        let payloads = self.prepare_externalized_context(id, &mut context, threshold_bytes).await?;
        self.inner.update_prepared_context(id, &context, &payloads).await
    }

    async fn update_prepared_context_cas(
        &self,
        id: InstanceId,
        context: &ExecutionContext,
        payloads: &[crate::externalizing::ExternalizedRef],
        expected_updated_at: DateTime<Utc>,
        claim_token: Option<DateTime<Utc>>,
    ) -> Result<bool, StorageError> {
        let context = self.encrypt_context(id, context)?;
        let mut sealed = Vec::with_capacity(payloads.len());
        for (key, payload) in payloads {
            sealed.push((key.clone(), self.seal_externalized(id, key, payload).await?));
        }
        self.inner
            .update_prepared_context_cas(id, context.as_ref(), &sealed, expected_updated_at, claim_token)
            .await
    }

    async fn create_instance_with_dedupe(
        &self,
        scope: &crate::DedupeScope,
        key: &str,
        instance: &TaskInstance,
    ) -> Result<crate::EmitDedupeOutcome, StorageError> {
        let encrypted = self.encrypt_instance(instance)?;
        self.inner
            .create_instance_with_dedupe(scope, key, encrypted.as_ref())
            .await
    }

    // --- Pass-through InstanceStore methods ---

    async fn update_instance_state(&self, id: InstanceId, new_state: orch8_types::instance::InstanceState, next_fire_at: Option<DateTime<Utc>>) -> Result<(), StorageError>;
    async fn batch_reschedule_instances(&self, ids: &[InstanceId], fire_at: DateTime<Utc>) -> Result<(), StorageError>;
    async fn conditional_update_instance_state(&self, id: InstanceId, expected_state: orch8_types::instance::InstanceState, new_state: orch8_types::instance::InstanceState, next_fire_at: Option<DateTime<Utc>>) -> Result<bool, StorageError>;
    async fn conditional_update_claimed_instance_state(&self, id: InstanceId, claimed_at: DateTime<Utc>, expected_state: orch8_types::instance::InstanceState, new_state: orch8_types::instance::InstanceState, next_fire_at: Option<DateTime<Utc>>) -> Result<bool, StorageError>;
    async fn commit_lifecycle_transition(&self, transition: crate::LifecycleTransition<'_>) -> Result<bool, StorageError>;
    async fn conditional_update_instance_state_with_outbox(&self, id: InstanceId, expected_state: orch8_types::instance::InstanceState, new_state: orch8_types::instance::InstanceState, next_fire_at: Option<DateTime<Utc>>, entries: &[orch8_types::webhook_outbox::WebhookOutboxEntry]) -> Result<bool, StorageError>;
    async fn conditional_update_claimed_instance_state_with_outbox(&self, id: InstanceId, claimed_at: DateTime<Utc>, expected_state: orch8_types::instance::InstanceState, new_state: orch8_types::instance::InstanceState, next_fire_at: Option<DateTime<Utc>>, entries: &[orch8_types::webhook_outbox::WebhookOutboxEntry]) -> Result<bool, StorageError>;
    async fn update_instance_sequence(&self, id: InstanceId, new_sequence_id: orch8_types::ids::SequenceId) -> Result<(), StorageError>;
    async fn count_instances(&self, filter: &orch8_types::filter::InstanceFilter) -> Result<u64, StorageError>;
    async fn any_instance_in_state(&self, state: orch8_types::instance::InstanceState) -> Result<bool, StorageError>;
    async fn list_orphaned_children(&self, limit: u32) -> Result<Vec<orch8_types::ids::InstanceId>, StorageError>;
    async fn bulk_update_state(&self, filter: &orch8_types::filter::InstanceFilter, new_state: orch8_types::instance::InstanceState) -> Result<u64, StorageError>;
    async fn bulk_reschedule(&self, filter: &orch8_types::filter::InstanceFilter, offset_secs: i64) -> Result<u64, StorageError>;
    async fn ensure_instance_run_started(&self, id: InstanceId, run_id: &str, started_at: DateTime<Utc>) -> Result<(), StorageError>;
    async fn ensure_instance_run_started_claimed(&self, id: InstanceId, run_id: &str, started_at: DateTime<Utc>, claim_token: DateTime<Utc>) -> Result<bool, StorageError>;
    async fn reset_instance_run(&self, id: InstanceId, run_id: &str) -> Result<(), StorageError>;
    // Pass-through: the counter lives in `context.runtime`, which is never
    // encrypted (only `context.data` is), so the inner backend's atomic
    // increment is correct as-is.
    async fn increment_total_steps(&self, id: InstanceId) -> Result<u32, StorageError>;
    async fn update_instance_current_step_started_at(&self, id: InstanceId, ts: DateTime<Utc>) -> Result<(), StorageError>;
    async fn count_running_by_concurrency_key(&self, tenant_id: &str, concurrency_key: &str) -> Result<i64, StorageError>;
    async fn count_running_by_concurrency_keys(&self, keys: &[(&str, &str)]) -> Result<std::collections::HashMap<(String, String), i64>, StorageError>;
    async fn concurrency_position(&self, instance_id: InstanceId, concurrency_key: &str) -> Result<i64, StorageError>;
    async fn recover_stale_instances(&self, stale_threshold: std::time::Duration) -> Result<u64, StorageError>;
    async fn verify_instance_claim(&self, instance_id: InstanceId, tenant_id: &orch8_types::ids::TenantId, claimed_at: DateTime<Utc>) -> Result<bool, StorageError>;
    async fn heartbeat_instance(&self, instance_id: InstanceId, claimed_at: DateTime<Utc>) -> Result<crate::InstanceLease, StorageError>;
    async fn inject_blocks(&self, instance_id: InstanceId, blocks_json: &serde_json::Value) -> Result<(), StorageError>;
    async fn inject_blocks_at_position(&self, instance_id: InstanceId, new_blocks_json: &serde_json::Value, position: Option<usize>) -> Result<serde_json::Value, StorageError>;
    async fn get_injected_blocks(&self, instance_id: InstanceId) -> Result<Option<serde_json::Value>, StorageError>;
    async fn record_or_get_emit_dedupe(&self, scope: &crate::DedupeScope, key: &str, candidate_child: InstanceId) -> Result<crate::EmitDedupeOutcome, StorageError>;
    async fn delete_expired_emit_event_dedupe(&self, older_than: DateTime<Utc>, limit: u32) -> Result<u64, StorageError>;

    async fn batch_save_externalized_state(
        &self,
        instance_id: InstanceId,
        entries: &[(String, serde_json::Value)],
    ) -> Result<(), StorageError> {
        let mut encrypted: Vec<(String, serde_json::Value)> = Vec::with_capacity(entries.len());
        for (k, v) in entries {
            encrypted.push((k.clone(), self.seal_externalized(instance_id, k, v).await?));
        }
        crate::InstanceStore::batch_save_externalized_state(&*self.inner, instance_id, &encrypted)
            .await
    }
    }
}

// ============================================================================
// Sub-trait 3: ExecutionTreeStore -- pure pass-through
// ============================================================================

passthrough_impl! {
    impl crate::ExecutionTreeStore for EncryptingStorage {
        async fn create_execution_node(&self, node: &orch8_types::execution::ExecutionNode) -> Result<(), StorageError>;
        async fn create_execution_nodes_batch(&self, nodes: &[orch8_types::execution::ExecutionNode]) -> Result<(), StorageError>;
    async fn create_execution_nodes_batch_claimed(&self, instance_id: InstanceId, nodes: &[orch8_types::execution::ExecutionNode], claim_token: DateTime<Utc>) -> Result<bool, StorageError>;

    async fn update_nodes_state_claimed(&self, instance_id: InstanceId, node_ids: &[orch8_types::ids::ExecutionNodeId], state: orch8_types::execution::NodeState, claim_token: DateTime<Utc>) -> Result<bool, StorageError>;

    async fn batch_activate_nodes_claimed(&self, instance_id: InstanceId, node_ids: &[orch8_types::ids::ExecutionNodeId], claim_token: DateTime<Utc>) -> Result<bool, StorageError>;

        async fn get_execution_tree(&self, instance_id: InstanceId) -> Result<Vec<orch8_types::execution::ExecutionNode>, StorageError>;
        async fn get_execution_tree_page(&self, instance_id: InstanceId, after: Option<orch8_types::ids::ExecutionNodeId>, limit: u32) -> Result<Vec<orch8_types::execution::ExecutionNode>, StorageError>;
        async fn update_node_state(&self, node_id: orch8_types::ids::ExecutionNodeId, state: orch8_types::execution::NodeState) -> Result<(), StorageError>;
    async fn update_node_state_claimed(&self, instance_id: InstanceId, node_id: orch8_types::ids::ExecutionNodeId,
        state: orch8_types::execution::NodeState, claim_token: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, StorageError>;

        async fn batch_activate_nodes(&self, node_ids: &[orch8_types::ids::ExecutionNodeId]) -> Result<(), StorageError>;
        async fn update_nodes_state(&self, node_ids: &[orch8_types::ids::ExecutionNodeId], state: orch8_types::execution::NodeState) -> Result<(), StorageError>;
        async fn get_children(&self, parent_id: orch8_types::ids::ExecutionNodeId) -> Result<Vec<orch8_types::execution::ExecutionNode>, StorageError>;
        async fn delete_execution_tree(&self, instance_id: InstanceId) -> Result<(), StorageError>;
    }
}

// ============================================================================
// Sub-trait 4: OutputStore -- pass-through (context encryption handled via
// InstanceStore methods that OutputStore calls reference)
// ============================================================================

passthrough_impl! {
    impl crate::OutputStore for EncryptingStorage {
    async fn save_block_output(
        &self,
        output: &orch8_types::output::BlockOutput,
    ) -> Result<(), StorageError> {
        let encrypted = self.encrypt_block_output(output)?;
        self.inner.save_block_output(encrypted.as_ref()).await
    }
    async fn save_block_output_claimed(&self, output: &orch8_types::output::BlockOutput, claim_token: chrono::DateTime<chrono::Utc>) -> Result<bool, StorageError> {
        let encrypted = self.encrypt_block_output(output)?;
        self.inner.save_block_output_claimed(encrypted.as_ref(), claim_token).await
    }
    async fn get_block_output_claimed(&self, instance_id: InstanceId, tenant: &TenantId, block_id: &orch8_types::ids::BlockId, claim_token: DateTime<Utc>) -> Result<crate::ClaimedRead<Option<orch8_types::output::BlockOutput>>, StorageError> {
        let mut read = self.inner.get_block_output_claimed(instance_id, tenant, block_id, claim_token).await?;
        if let crate::ClaimedRead::Value(Some(ref mut output)) = read { self.decrypt_block_output(output)?; }
        Ok(read)
    }
    async fn get_scoped_block_output_attempt(
        &self, tenant: &TenantId, instance_id: InstanceId, block_id: &orch8_types::ids::BlockId, attempt: u16,
    ) -> Result<Option<orch8_types::output::BlockOutput>, StorageError> {
        let mut output = self.inner.get_scoped_block_output_attempt(tenant, instance_id, block_id, attempt).await?;
        if let Some(row) = &mut output {
            self.decrypt_block_output(row)?;
        }
        Ok(output)
    }

    async fn get_block_output(
        &self,
        instance_id: InstanceId,
        block_id: &orch8_types::ids::BlockId,
    ) -> Result<Option<orch8_types::output::BlockOutput>, StorageError> {
        let mut out = self.inner.get_block_output(instance_id, block_id).await?;
        if let Some(ref mut o) = out {
            self.decrypt_block_output(o)?;
        }
        Ok(out)
    }
    async fn get_block_outputs_batch(
        &self,
        keys: &[(InstanceId, &orch8_types::ids::BlockId)],
    ) -> Result<
        std::collections::HashMap<
            (InstanceId, orch8_types::ids::BlockId),
            orch8_types::output::BlockOutput,
        >,
        StorageError,
    > {
        let mut out = self.inner.get_block_outputs_batch(keys).await?;
        for o in out.values_mut() {
            self.decrypt_block_output(o)?;
        }
        Ok(out)
    }
    async fn get_latest_completed_outputs(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<orch8_types::output::BlockOutput>, StorageError> {
        let mut out = self.inner.get_latest_completed_outputs(instance_id).await?;
        for output in &mut out {
            self.decrypt_block_output(output)?;
        }
        Ok(out)
    }
    async fn get_comparison_outputs(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<orch8_types::output::BlockOutput>, StorageError> {
        let mut out = self.inner.get_comparison_outputs(instance_id).await?;
        for output in &mut out {
            self.decrypt_block_output(output)?;
        }
        Ok(out)
    }
    async fn get_latest_diagnostic_outputs(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<orch8_types::output::BlockOutput>, StorageError> {
        let mut out = self.inner.get_latest_diagnostic_outputs(instance_id).await?;
        for output in &mut out {
            self.decrypt_block_output(output)?;
        }
        Ok(out)
    }
    async fn get_all_outputs(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<orch8_types::output::BlockOutput>, StorageError> {
        let mut out = self.inner.get_all_outputs(instance_id).await?;
        for o in &mut out {
            self.decrypt_block_output(o)?;
        }
        Ok(out)
    }
    async fn get_outputs_after_created_at(
        &self,
        instance_id: InstanceId,
        after: Option<DateTime<Utc>>,
    ) -> Result<Vec<orch8_types::output::BlockOutput>, StorageError> {
        let mut out = self
            .inner
            .get_outputs_after_created_at(instance_id, after)
            .await?;
        for o in &mut out {
            self.decrypt_block_output(o)?;
        }
        Ok(out)
    }
    async fn get_completed_block_ids(&self, instance_id: InstanceId) -> Result<Vec<orch8_types::ids::BlockId>, StorageError>;
    async fn get_completed_block_ids_batch(&self, instance_ids: &[InstanceId]) -> Result<std::collections::HashMap<InstanceId, Vec<orch8_types::ids::BlockId>>, StorageError>;

    async fn save_output_and_conditional_transition(
        &self,
        output: &orch8_types::output::BlockOutput,
        expected_state: orch8_types::instance::InstanceState,
        new_state: orch8_types::instance::InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<bool, StorageError> {
        let encrypted = self.encrypt_block_output(output)?;
        self.inner.save_output_and_conditional_transition(encrypted.as_ref(), expected_state, new_state, next_fire_at).await
    }
    async fn save_output_and_claimed_transition(
        &self,
        output: &orch8_types::output::BlockOutput,
        new_state: orch8_types::instance::InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
        claim_token: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        let encrypted = self.encrypt_block_output(output)?;
        self.inner.save_output_and_claimed_transition(encrypted.as_ref(), new_state, next_fire_at, claim_token).await
    }
    async fn save_output_and_transition(
        &self,
        output: &orch8_types::output::BlockOutput,
        instance_id: InstanceId,
        new_state: orch8_types::instance::InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<(), StorageError> {
        let encrypted_output = self.encrypt_block_output(output)?;
        self.inner
            .save_output_and_transition(
                encrypted_output.as_ref(),
                instance_id,
                new_state,
                next_fire_at,
            )
            .await
    }
    async fn save_output_merge_context_and_transition(
        &self,
        output: &orch8_types::output::BlockOutput,
        instance_id: InstanceId,
        context: &ExecutionContext,
        new_state: orch8_types::instance::InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<(), StorageError> {
        let encrypted_output = self.encrypt_block_output(output)?;
        let encrypted = self.encrypt_context(instance_id, context)?;
        self.inner
            .save_output_merge_context_and_transition(
                encrypted_output.as_ref(),
                instance_id,
                encrypted.as_ref(),
                new_state,
                next_fire_at,
            )
            .await
    }
    async fn save_output_complete_node_and_transition(
        &self,
        output: &orch8_types::output::BlockOutput,
        node_id: orch8_types::ids::ExecutionNodeId,
        instance_id: InstanceId,
        new_state: orch8_types::instance::InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<(), StorageError> {
        let encrypted_output = self.encrypt_block_output(output)?;
        self.inner
            .save_output_complete_node_and_transition(
                encrypted_output.as_ref(),
                node_id,
                instance_id,
                new_state,
                next_fire_at,
            )
            .await
    }
    async fn save_output_complete_node_merge_context_and_transition(
        &self,
        output: &orch8_types::output::BlockOutput,
        node_id: orch8_types::ids::ExecutionNodeId,
        instance_id: InstanceId,
        context: &ExecutionContext,
        new_state: orch8_types::instance::InstanceState,
        next_fire_at: Option<DateTime<Utc>>,
    ) -> Result<(), StorageError> {
        let encrypted_output = self.encrypt_block_output(output)?;
        let encrypted = self.encrypt_context(instance_id, context)?;
        self.inner
            .save_output_complete_node_merge_context_and_transition(
                encrypted_output.as_ref(),
                node_id,
                instance_id,
                encrypted.as_ref(),
                new_state,
                next_fire_at,
            )
            .await
    }
    async fn delete_block_outputs(&self, instance_id: InstanceId, block_id: &orch8_types::ids::BlockId) -> Result<u64, StorageError>;
    async fn delete_block_outputs_batch_claimed(&self, instance_id: InstanceId, block_ids: &[orch8_types::ids::BlockId], claim_token: DateTime<Utc>) -> Result<Option<u64>, StorageError>;
    async fn compact_block_outputs(&self, instance_id: InstanceId, block_ids: &[&orch8_types::ids::BlockId], retain: u32, claim_token: Option<DateTime<Utc>>) -> Result<Option<u64>, StorageError>;
    async fn delete_block_output_by_id_claimed(&self, instance_id: InstanceId, id: Uuid, claim_token: DateTime<Utc>) -> Result<bool, StorageError>;

    async fn delete_block_outputs_batch(&self, instance_id: InstanceId, block_ids: &[orch8_types::ids::BlockId]) -> Result<u64, StorageError>;
    async fn delete_all_block_outputs(&self, instance_id: InstanceId) -> Result<u64, StorageError>;
    async fn delete_sentinel_block_outputs(&self, instance_id: InstanceId) -> Result<u64, StorageError>;
    async fn delete_block_output_by_id(&self, id: Uuid) -> Result<(), StorageError>;

    async fn get_replay_output_keys(&self, instance_id: InstanceId, max_history_rows: u32) -> Result<Option<Vec<crate::ReplayOutputKey>>, StorageError>;

    async fn get_inline_output_by_id(
        &self,
        instance_id: InstanceId,
        id: Uuid,
    ) -> Result<Option<orch8_types::output::BlockOutput>, StorageError> {
        let mut output = self.inner.get_inline_output_by_id(instance_id, id).await?;
        if let Some(row) = &mut output {
            self.decrypt_block_output(row)?;
        }
        Ok(output)
    }

    async fn get_outputs_page(
        &self,
        instance_id: InstanceId,
        limit: u32,
        offset: u64,
    ) -> Result<Vec<orch8_types::output::BlockOutput>, StorageError> {
        let mut out = self
            .inner
            .get_outputs_page(instance_id, limit, offset)
            .await?;
        for o in &mut out {
            self.decrypt_block_output(o)?;
        }
        Ok(out)
    }
    // Pass-through: this is a raw row copy on the inner backend, so a
    // ciphertext `output` column is copied verbatim -- consistent with what
    // `save_block_output` would have written for the destination instance.
    async fn copy_block_outputs(&self, src: InstanceId, dst: InstanceId, block_ids: &[orch8_types::ids::BlockId]) -> Result<u64, StorageError>;
    }
}

// ============================================================================
// Sub-trait 5: SignalStore -- pure pass-through
// ============================================================================

passthrough_impl! {
    impl crate::SignalStore for EncryptingStorage {
    async fn list_signal_history_page(&self, instance: InstanceId, after: Option<Uuid>, limit: u32) -> Result<Vec<orch8_types::signal::Signal>, StorageError> {
        let mut signals = self.inner.list_signal_history_page(instance, after, limit).await?;
        for signal in &mut signals {
            self.decrypt_signal(signal)?;
        }
        Ok(signals)
    }
    async fn enqueue_signal(
        &self,
        signal: &orch8_types::signal::Signal,
    ) -> Result<(), StorageError> {
        let encrypted = self.encrypt_signal(signal)?;
        self.inner.enqueue_signal(encrypted.as_ref()).await
    }
    async fn enqueue_signal_for_caller(&self, caller: InstanceId, tenant: &TenantId, signal: &orch8_types::signal::Signal, claim_token: Option<DateTime<Utc>>) -> Result<bool, StorageError> {
        let encrypted = self.encrypt_signal(signal)?;
        self.inner.enqueue_signal_for_caller(caller, tenant, encrypted.as_ref(), claim_token).await
    }
    async fn enqueue_signal_if_active(
        &self,
        signal: &orch8_types::signal::Signal,
    ) -> Result<(), StorageError> {
        let encrypted = self.encrypt_signal(signal)?;
        self.inner
            .enqueue_signal_if_active(encrypted.as_ref())
            .await
    }
    async fn get_pending_signals(
        &self,
        instance_id: InstanceId,
    ) -> Result<Vec<orch8_types::signal::Signal>, StorageError> {
        let mut signals = self.inner.get_pending_signals(instance_id).await?;
        for s in &mut signals {
            self.decrypt_signal(s)?;
        }
        Ok(signals)
    }
    async fn get_pending_signals_batch(
        &self,
        instance_ids: &[InstanceId],
    ) -> Result<std::collections::HashMap<InstanceId, Vec<orch8_types::signal::Signal>>, StorageError>
    {
        let mut batch = self.inner.get_pending_signals_batch(instance_ids).await?;
        for signals in batch.values_mut() {
            for s in signals {
                self.decrypt_signal(s)?;
            }
        }
        Ok(batch)
    }
    async fn defer_cancel_signal(&self, instance_id: InstanceId, signal_id: Uuid) -> Result<(), StorageError>;
    async fn has_deferred_cancel(&self, instance_id: InstanceId) -> Result<bool, StorageError>;
    async fn mark_signal_delivered(&self, signal_id: Uuid) -> Result<(), StorageError>;
    async fn mark_signal_delivered_claimed(&self, instance_id: InstanceId, signal_id: Uuid, claim_token: DateTime<Utc>) -> Result<bool, StorageError>;
    async fn mark_signals_delivered(&self, signal_ids: &[Uuid]) -> Result<(), StorageError>;
    async fn get_signalled_instance_ids(&self, limit: u32) -> Result<Vec<(InstanceId, orch8_types::instance::InstanceState)>, StorageError>;
    async fn ingest_event(&self, envelope: &orch8_types::event_correlation::EventEnvelope) -> Result<bool, StorageError>;
    async fn get_event(&self, id: Uuid) -> Result<Option<orch8_types::event_correlation::EventEnvelope>, StorageError>;
    async fn get_event_by_identity(&self, tenant_id: &str, event_name: &str, producer_event_id: &str) -> Result<Option<orch8_types::event_correlation::EventEnvelope>, StorageError>;
    async fn list_events(&self, tenant_id: &str, status: Option<orch8_types::event_correlation::EventStatus>, limit: u32) -> Result<Vec<orch8_types::event_correlation::EventEnvelope>, StorageError>;
    async fn list_events_page(&self, tenant_id: &str, status: Option<orch8_types::event_correlation::EventStatus>, limit: u32, offset: u32) -> Result<Vec<orch8_types::event_correlation::EventEnvelope>, StorageError>;
    async fn find_pending_events(&self, tenant_id: &str, event_names: &[String], correlation_key: &str) -> Result<Vec<orch8_types::event_correlation::EventEnvelope>, StorageError>;
    async fn consume_events(&self, event_ids: &[Uuid], instance_id: InstanceId) -> Result<u64, StorageError>;
    async fn upsert_event_wait(&self, wait: &orch8_types::event_correlation::EventWait) -> Result<(), StorageError>;
    async fn register_event_wait(&self, wait: &orch8_types::event_correlation::EventWait) -> Result<orch8_types::event_correlation::EventWait, StorageError>;
    async fn match_event_wait(&self, wait: &orch8_types::event_correlation::EventWait, event_id: Option<Uuid>, notification: &orch8_types::signal::Signal) -> Result<Option<crate::EventMatch>, StorageError> {
        let encrypted = self.encrypt_signal(notification)?;
        self.inner.match_event_wait(wait, event_id, encrypted.as_ref()).await
    }
    async fn upsert_event_wait_claimed(&self, wait: &orch8_types::event_correlation::EventWait, claim_token: chrono::DateTime<chrono::Utc>) -> Result<Option<orch8_types::event_correlation::EventWait>, StorageError>;
    async fn delete_event_waits_for_blocks(&self, instance_id: InstanceId, blocks: &[String]) -> Result<u64, StorageError>;
    async fn delete_event_waits_for_blocks_claimed(&self, instance_id: InstanceId, blocks: &[String], claim_token: chrono::DateTime<chrono::Utc>) -> Result<Option<u64>, StorageError>;
    async fn get_event_wait(&self, instance_id: InstanceId, block_id: &str) -> Result<Option<orch8_types::event_correlation::EventWait>, StorageError>;
    async fn find_waiting_event_waits(&self, tenant_id: &str, event_name: &str, correlation_key: &str) -> Result<Vec<orch8_types::event_correlation::EventWait>, StorageError>;
    async fn update_event_wait(&self, wait: &orch8_types::event_correlation::EventWait, expected_status: orch8_types::event_correlation::WaitStatus, expected_matched_event_ids: &[Uuid]) -> Result<bool, StorageError>;
    async fn expire_events_before(&self, cutoff: chrono::DateTime<chrono::Utc>) -> Result<u64, StorageError>;
    }
}

// ============================================================================
// Sub-trait 6: WorkerStore -- pure pass-through
// ============================================================================

passthrough_impl! {
    impl crate::WorkerStore for EncryptingStorage {
    async fn claim_worker_tasks_with_transport(&self,request:&crate::worker_claim::WorkerClaimRequest)->Result<crate::worker_claim::WorkerClaimBatch,StorageError> {
        let mut batch = self.inner.claim_worker_tasks_with_transport(request).await?;
        for task in batch.tasks_mut() {
            self.decrypt_worker_task(task)?;
        }
        Ok(batch)
    }
    async fn claim_worker_tasks_with_authority(&self,request:&crate::worker_claim::WorkerClaimRequest)->Result<Vec<orch8_types::worker::WorkerTask>,StorageError>{
        let mut tasks=self.inner.claim_worker_tasks_with_authority(request).await?;
        for task in &mut tasks{self.decrypt_worker_task(task)?;}Ok(tasks)
    }
    async fn get_worker_delegation_context(&self,tenant:&TenantId,task_id:Uuid,claim:&orch8_types::worker::WorkerClaim)->Result<Option<orch8_types::delegation_definition::claim::DelegationClaimContext>,StorageError>;
    async fn get_worker_callback(&self,tenant:Option<&TenantId>, token:&str)->Result<Option<crate::worker_callback::WorkerCallbackBinding>,StorageError>;
    async fn get_worker_issued_claim(&self,tenant:Option<&TenantId>,task_id:Uuid,claim:&orch8_types::worker::WorkerClaim)->Result<Option<crate::worker_claim::WorkerIssuedClaim>,StorageError>;

    async fn create_worker_task(
        &self,
        task: &orch8_types::worker::WorkerTask,
    ) -> Result<(), StorageError> {
        let encrypted = self.encrypt_worker_task(task)?;
        self.inner.create_worker_task(encrypted.as_ref()).await
    }
    async fn verify_worker_admission(&self) -> Result<(), StorageError>;
    async fn prepare_worker_dispatch(&self, instance: &orch8_types::instance::TaskInstance, block_id: &orch8_types::ids::BlockId, selection: &crate::worker_invocation::WorkerDispatchSelection) -> Result<Option<crate::worker_invocation::WorkerDispatchFence>, StorageError>;
    async fn admit_worker_dispatch(&self,intent:&crate::worker_admission::WorkerDispatchIntent)->Result<crate::worker_admission::WorkerDispatchPublication,StorageError>{
        let task=self.encrypt_worker_task(&intent.task)?;
        let sealed=intent.encrypted(task.into_owned())?;
        self.inner.admit_worker_dispatch(&sealed).await
    }
    async fn list_worker_task_archive_page(&self, instance: &TaskInstance, after: Option<Uuid>, limit: u32) -> Result<Vec<crate::restore::WorkerTaskArchive>, StorageError>;
    async fn get_worker_dispatch_admission(&self,tenant_id:&TenantId,task_id:Uuid)->Result<Option<crate::worker_admission::WorkerDispatchAdmission>,StorageError>;
    async fn create_worker_task_bound(&self, task: &orch8_types::worker::WorkerTask, fence: &crate::worker_invocation::WorkerDispatchFence) -> Result<Option<Uuid>, StorageError> {
        let encrypted=self.encrypt_worker_task(task)?;
        self.inner.create_worker_task_bound(encrypted.as_ref(),fence).await
    }
    async fn get_worker_invocation(&self, tenant_id: &TenantId, task_id: Uuid) -> Result<Option<crate::worker_invocation::WorkerInvocation>, StorageError>;
    async fn get_worker_task(
        &self,
        task_id: Uuid,
    ) -> Result<Option<orch8_types::worker::WorkerTask>, StorageError> {
        let mut task = self.inner.get_worker_task(task_id).await?;
        if let Some(ref mut t) = task {
            self.decrypt_worker_task(t)?;
        }
        Ok(task)
    }
    async fn claim_worker_tasks(
        &self,
        handler_name: &str,
        worker_id: &str,
        limit: u32,
    ) -> Result<Vec<orch8_types::worker::WorkerTask>, StorageError> {
        let mut tasks = self
            .inner
            .claim_worker_tasks(handler_name, worker_id, limit)
            .await?;
        for t in &mut tasks {
            self.decrypt_worker_task(t)?;
        }
        Ok(tasks)
    }
    async fn claim_worker_tasks_for_tenant(
        &self,
        handler_name: &str,
        worker_id: &str,
        tenant_id: &orch8_types::TenantId,
        limit: u32,
    ) -> Result<Vec<orch8_types::worker::WorkerTask>, StorageError> {
        let mut tasks = self
            .inner
            .claim_worker_tasks_for_tenant(handler_name, worker_id, tenant_id, limit)
            .await?;
        for t in &mut tasks {
            self.decrypt_worker_task(t)?;
        }
        Ok(tasks)
    }
    async fn claim_worker_tasks_matching(
        &self,
        handler_name: &str,
        worker_id: &str,
        tenant_id: Option<&orch8_types::TenantId>,
        queue_name: Option<&str>,
        capabilities: &orch8_types::continuity::RuntimeCapabilities,
        limit: u32,
    ) -> Result<Vec<orch8_types::worker::WorkerTask>, StorageError> {
        let mut tasks = self
            .inner
            .claim_worker_tasks_matching(
                handler_name,
                worker_id,
                tenant_id,
                queue_name,
                capabilities,
                limit,
            )
            .await?;
        for task in &mut tasks {
            self.decrypt_worker_task(task)?;
        }
        Ok(tasks)
    }
    async fn get_worker_accepted_outcome(
        &self, tenant_id: Option<&TenantId>, task_id: Uuid, claim: &orch8_types::worker::WorkerClaim,
    ) -> Result<Option<crate::worker_outcome::WorkerAcceptedOutcome>, StorageError> {
        let mut outcome = self.inner.get_worker_accepted_outcome(tenant_id, task_id, claim).await?;
        if let Some(outcome) = &mut outcome
            && !outcome.is_logical_output() {
            outcome.output = self.decrypt_json_value(&outcome.output)?;
        }
        if let Some(delegation) = outcome.as_mut().and_then(|outcome| outcome.delegation.as_mut())
            && !delegation.is_logical() {
            delegation.body = self.decrypt_json_value(&delegation.body)?;
        }
        Ok(outcome)
    }
    async fn complete_worker_task(
        &self,
        task_id: Uuid,
        claim: &orch8_types::worker::WorkerClaim,
        output: &serde_json::Value,
    ) -> Result<bool, StorageError> {
        self.accept_worker_completion(task_id, claim, &crate::worker_outcome::WorkerCompletion::new(output.clone())).await
    }
    async fn claim_worker_outcome_recovery_page(&self, limit: u32) -> Result<Vec<crate::worker_outcome::WorkerOutcomeRecovery>, StorageError>;
    async fn apply_worker_outcome_integration(
        &self, integration: &crate::worker_outcome::WorkerOutcomeIntegration,
    ) -> Result<crate::worker_outcome::WorkerOutcomeApplication, StorageError> {
        let Some(raw) = self.inner.get_instance(integration.accepted.instance_id).await? else {
            return Ok(crate::worker_outcome::WorkerOutcomeApplication::Deferred);
        };
        let mut logical = raw.clone();
        self.decrypt_instance(&mut logical)?;
        if serde_json::to_value(&logical.context)? != serde_json::to_value(&integration.expected_context)? {
            return Ok(crate::worker_outcome::WorkerOutcomeApplication::ContextChanged);
        }
        let mut sealed = integration.clone();
        sealed.expected_context = raw.context;
        // These are logical application values, even if they resemble authentic ciphertext.
        sealed.output.output = self.encryptor.encrypt_value(&integration.output.output)
            .map_err(|error| StorageError::Encryption(error.to_string()))?;
        sealed.context.data = self.encryptor.encrypt_value_with_aad(
            &integration.context.data, &Self::instance_aad(integration.accepted.instance_id))
            .map_err(|error| StorageError::Encryption(error.to_string()))?;
        self.inner.apply_worker_outcome_integration(&sealed).await
    }
    async fn accept_worker_completion(
        &self, task_id: Uuid, claim: &orch8_types::worker::WorkerClaim,
        completion: &crate::worker_outcome::WorkerCompletion,
    ) -> Result<bool, StorageError> {
        completion.validate_stored()?;
        // Caller results are logical values even if they contain an authentic
        // application ciphertext. Only an already sealed private submission
        // may use the double-encryption guard.
        let output = if completion.stored_sealed {
            self.encrypt_json_value(&completion.output)?
        } else {
            self.encryptor.encrypt_value(&completion.output)
                .map_err(|error|StorageError::Encryption(error.to_string()))?
        };
        let mut sealed=completion.with_stored_output(output);
        if let Some(delegation) = &completion.delegation {
            let body = if completion.stored_sealed {
                self.encrypt_json_value(&delegation.body)?
            } else {
                self.encryptor.encrypt_value(&delegation.body)
                    .map_err(|error|StorageError::Encryption(error.to_string()))?
            };
            sealed.delegation = Some(delegation.with_stored_body(body));
        }
        self.inner.accept_worker_completion(task_id, claim, &sealed).await
    }
    async fn fail_worker_task(&self, task_id: Uuid, claim: &orch8_types::worker::WorkerClaim, message: &str, retryable: bool) -> Result<bool, StorageError>;
    async fn heartbeat_worker_task(&self, task_id: Uuid, claim: &orch8_types::worker::WorkerClaim) -> Result<bool, StorageError>;
    async fn checkpoint_worker_task(
        &self,
        task_id: Uuid,
        claim: &orch8_types::worker::WorkerClaim,
        expected_seq: u64,
        checkpoint: &serde_json::Value,
    ) -> Result<Option<u64>, StorageError> {
        let encrypted = self.encrypt_json_value(checkpoint)?;
        self.inner
            .checkpoint_worker_task(task_id, claim, expected_seq, &encrypted)
            .await
    }
    async fn record_worker_task_attempt_event(&self, event: &orch8_types::worker::WorkerTaskAttemptEvent) -> Result<(), StorageError>;
    async fn list_worker_task_attempt_events(&self, task_id: Uuid, limit: u32) -> Result<Vec<orch8_types::worker::WorkerTaskAttemptEvent>, StorageError>;
    async fn delete_worker_task(&self, task_id: Uuid) -> Result<(), StorageError>;

    async fn retry_worker_task(
        &self,
        old_task_id: Uuid,
        new_task: &orch8_types::worker::WorkerTask,
        node_id: Option<orch8_types::ids::ExecutionNodeId>,
        instance_id: orch8_types::ids::InstanceId,
        fire_at: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), StorageError> {
        let encrypted = self.encrypt_worker_task(new_task)?;
        self.inner
            .retry_worker_task(
                old_task_id,
                encrypted.as_ref(),
                node_id,
                instance_id,
                fire_at,
            )
            .await
    }
    async fn reap_stale_worker_tasks(&self, stale_threshold: std::time::Duration) -> Result<u64, StorageError>;
    async fn expire_timed_out_worker_tasks(&self) -> Result<u64, StorageError>;

    async fn list_expired_worker_leases(
        &self,
        default_lease: std::time::Duration,
        limit: u32,
    ) -> Result<Vec<orch8_types::worker::WorkerTask>, StorageError> {
        let mut tasks = self.inner.list_expired_worker_leases(default_lease, limit).await?;
        for t in &mut tasks {
            self.decrypt_worker_task(t)?;
        }
        Ok(tasks)
    }

    async fn list_timed_out_worker_tasks(
        &self,
        limit: u32,
    ) -> Result<Vec<orch8_types::worker::WorkerTask>, StorageError> {
        let mut tasks = self.inner.list_timed_out_worker_tasks(limit).await?;
        for t in &mut tasks {
            self.decrypt_worker_task(t)?;
        }
        Ok(tasks)
    }

    async fn list_stranded_worker_dispatches(
        &self,
        created_before: chrono::DateTime<chrono::Utc>,
        limit: u32,
    ) -> Result<Vec<orch8_types::worker::WorkerTask>, StorageError> {
        let mut tasks = self
            .inner
            .list_stranded_worker_dispatches(created_before, limit)
            .await?;
        for t in &mut tasks {
            self.decrypt_worker_task(t)?;
        }
        Ok(tasks)
    }

    async fn finalize_stranded_worker_dispatch(
        &self,
        task_id: uuid::Uuid,
        attempt: u16,
        effect: Option<&crate::worker_invocation::WorkerDispatchEffect>,
        continuity_epoch: Option<u64>,
    ) -> Result<bool, StorageError> {
        self.inner
            .finalize_stranded_worker_dispatch(task_id, attempt, effect, continuity_epoch)
            .await
    }

    async fn resolve_worker_task(&self,resolution:&orch8_types::worker::WorkerTaskResolution)->Result<bool,StorageError>{
        self.resolve_worker_task_with_evidence(resolution,&crate::worker_resolution::WorkerResolutionEvidence::new(resolution)).await
    }
    async fn get_worker_resolution_outcome_by_id(&self,tenant:&TenantId,id:Uuid)->Result<Option<crate::worker_resolution::WorkerResolutionOutcome>,StorageError>{
        let mut report=self.inner.get_worker_resolution_outcome_by_id(tenant,id).await?;
        if let Some(report)=&mut report && !report.is_logical_reason(){report.reason=self.decrypt_json_value(&report.reason)?;}
        Ok(report)
    }
    async fn claim_worker_resolution_recovery_page(&self,limit:u32)->Result<Vec<crate::worker_resolution_application::WorkerResolutionRecovery>,StorageError>;
    async fn apply_worker_resolution_integration(&self,plan:&crate::worker_resolution_application::WorkerResolutionIntegration)->Result<crate::worker_resolution_application::WorkerResolutionApplication,StorageError>{
        plan.validate()?;
        let mut sealed=plan.clone();
        if let orch8_types::worker::WorkerTaskResolutionAction::Retry{retry_task,retry_output,..}=&mut sealed.action {
            **retry_task=self.encrypt_worker_task(retry_task)?.into_owned();
            if let Some(output)=retry_output{**output=self.encrypt_block_output(output)?.into_owned();}
        }
        if let orch8_types::worker::WorkerTaskResolutionAction::FailNode{failure_output:Some(output),..}=&mut sealed.action {
            **output=self.encrypt_block_output(output)?.into_owned();
        }
        self.inner.apply_worker_resolution_integration(&sealed).await
    }
    async fn get_worker_resolution_outcome(&self,tenant_id:Option<&TenantId>,task_id:Uuid,claim:Option<&orch8_types::worker::WorkerClaim>)->Result<Option<crate::worker_resolution::WorkerResolutionOutcome>,StorageError>{
        let mut report=self.inner.get_worker_resolution_outcome(tenant_id,task_id,claim).await?;
        if let Some(report)=&mut report && !report.is_logical_reason() {report.reason=self.decrypt_json_value(&report.reason)?;}
        Ok(report)
    }
    async fn resolve_worker_task_with_evidence(
        &self,
        resolution: &orch8_types::worker::WorkerTaskResolution,
        evidence: &crate::worker_resolution::WorkerResolutionEvidence,
    ) -> Result<bool, StorageError> {
        use orch8_types::worker::WorkerTaskResolutionAction as Action;
        evidence.validate(resolution)?;
        let body=if evidence.sealed {self.encrypt_json_value(&evidence.reason)?} else {
            self.encryptor.encrypt_value(&evidence.reason).map_err(|e|StorageError::Encryption(e.to_string()))?
        };
        let evidence=evidence.with_stored_reason(body);

        if let Action::Retry {
            retry_task,
            retry_output,
            node_id,
            fire_at,
        } = &resolution.action
        {
            let encrypted = self.encrypt_worker_task(retry_task)?.into_owned();
            let mut sealed = resolution.clone();
            sealed.action = Action::Retry {
                retry_task: Box::new(encrypted),
                retry_output: retry_output.as_deref().map(|output|self.encrypt_block_output(output).map(|sealed|Box::new(sealed.into_owned()))).transpose()?,
                node_id: *node_id,
                fire_at: *fire_at,
            };
            return self.inner.resolve_worker_task_with_evidence(&sealed,&evidence).await;
        }
        if let Action::FailNode { failure_output: Some(output), node_id, fire_at } = &resolution.action {
            let mut sealed = resolution.clone();
            sealed.action = Action::FailNode {
                failure_output: Some(Box::new(self.encrypt_block_output(output)?.into_owned())),
                node_id: *node_id,
                fire_at: *fire_at,
            };
            return self.inner.resolve_worker_task_with_evidence(&sealed,&evidence).await;
        }
        self.inner.resolve_worker_task_with_evidence(resolution,&evidence).await
    }
    async fn cancel_worker_tasks_for_blocks_claimed(&self, instance_id: InstanceId, block_ids: &[String], claim_token: DateTime<Utc>) -> Result<Option<u64>, StorageError>;

    async fn cancel_worker_tasks_for_blocks(&self, instance_id: Uuid, block_ids: &[String]) -> Result<u64, StorageError>;
    async fn cancel_worker_tasks_for_block(&self, instance_id: Uuid, block_id: &str) -> Result<u64, StorageError>;

    async fn held_worker_tasks_with_transport(
        &self,
        request: &crate::worker_claim::WorkerReconnectRequest,
        protocol: Option<&orch8_types::delegation_definition::protocol::DelegationProtocolCapabilities>,
    ) -> Result<crate::worker_claim::WorkerClaimBatch, StorageError> {
        let mut batch = self.inner.held_worker_tasks_with_transport(request, protocol).await?;
        for task in batch.tasks_mut() { self.decrypt_worker_task(task)?; }
        Ok(batch)
    }

    async fn held_worker_tasks_for_reporter(
        &self,
        request: &crate::worker_claim::WorkerReconnectRequest,
    ) -> Result<Vec<orch8_types::worker::WorkerTask>, StorageError> {
        let mut tasks = self.inner.held_worker_tasks_for_reporter(request).await?;
        for task in &mut tasks { self.decrypt_worker_task(task)?; }
        Ok(tasks)
    }

    async fn list_worker_tasks(
        &self,
        filter: &orch8_types::worker_filter::WorkerTaskFilter,
        pagination: &orch8_types::filter::Pagination,
    ) -> Result<Vec<orch8_types::worker::WorkerTask>, StorageError> {
        let mut tasks = self.inner.list_worker_tasks(filter, pagination).await?;
        for t in &mut tasks {
            self.decrypt_worker_task(t)?;
        }
        Ok(tasks)
    }
    async fn worker_task_stats(&self, tenant_id: Option<&orch8_types::ids::TenantId>, window_secs: Option<u32>) -> Result<orch8_types::worker_filter::WorkerTaskStats, StorageError>;
    async fn pending_worker_task_depth(&self, limit: u32) -> Result<Vec<orch8_types::placement::QueueDepthRow>, StorageError>;

    async fn claim_worker_tasks_from_queue(
        &self,
        queue_name: &str,
        handler_name: &str,
        worker_id: &str,
        limit: u32,
    ) -> Result<Vec<orch8_types::worker::WorkerTask>, StorageError> {
        let mut tasks = self
            .inner
            .claim_worker_tasks_from_queue(queue_name, handler_name, worker_id, limit)
            .await?;
        for t in &mut tasks {
            self.decrypt_worker_task(t)?;
        }
        Ok(tasks)
    }
    async fn claim_worker_tasks_from_queue_for_tenant(
        &self,
        queue_name: &str,
        handler_name: &str,
        worker_id: &str,
        tenant_id: &orch8_types::TenantId,
        limit: u32,
    ) -> Result<Vec<orch8_types::worker::WorkerTask>, StorageError> {
        let mut tasks = self
            .inner
            .claim_worker_tasks_from_queue_for_tenant(
                queue_name,
                handler_name,
                worker_id,
                tenant_id,
                limit,
            )
            .await?;
        for t in &mut tasks {
            self.decrypt_worker_task(t)?;
        }
        Ok(tasks)
    }

    async fn record_worker_observation(&self, observation: &crate::worker_inventory::WorkerObservation<'_>) -> Result<(), StorageError>;
    async fn close_worker_observation(&self, session_id: Uuid) -> Result<(), StorageError>;
    async fn worker_route_observations(&self, route: &crate::worker_inventory::WorkerRoute<'_>) -> Result<Vec<crate::worker_inventory::RouteObservation>, StorageError>;
    async fn upsert_worker_registration(&self, registration: &orch8_types::worker::WorkerRegistration) -> Result<(), StorageError>;
    async fn list_worker_registrations(&self, seen_within_secs: Option<i64>) -> Result<Vec<orch8_types::worker::WorkerRegistration>, StorageError>;
    async fn claimed_task_counts_by_worker(&self, tenant_id: Option<&orch8_types::TenantId>) -> Result<Vec<(String, i64)>, StorageError>;
    async fn park_webhook(&self, entry: &orch8_types::webhook_outbox::WebhookOutboxEntry) -> Result<(), StorageError>;
    async fn list_webhook_outbox(&self, limit: u32) -> Result<Vec<orch8_types::webhook_outbox::WebhookOutboxEntry>, StorageError>;
    async fn get_webhook_outbox(&self, id: Uuid) -> Result<Option<orch8_types::webhook_outbox::WebhookOutboxEntry>, StorageError>;
    async fn parked_webhook_inventory_page(&self, after: Option<Uuid>, limit: u32) -> Result<Vec<orch8_types::webhook_outbox::ParkedWebhookSummary>, StorageError>;
    async fn list_parked_webhooks_for_delivery(&self, delivery_id: Uuid, limit: u32) -> Result<Vec<orch8_types::webhook_outbox::WebhookOutboxEntry>, StorageError>;
    async fn discard_parked_webhook_outbox(&self, id: Uuid) -> Result<bool, StorageError>;
    async fn delete_webhook_outbox(&self, id: Uuid) -> Result<(), StorageError>;
    async fn claim_due_webhook_outbox(&self, now: DateTime<Utc>, limit: u32) -> Result<Vec<orch8_types::webhook_outbox::WebhookOutboxEntry>, StorageError>;
    async fn claim_webhook_outbox_row(&self, id: Uuid, claimed_at: DateTime<Utc>) -> Result<bool, StorageError>;
    async fn fail_webhook_outbox_attempt(&self, id: Uuid, last_error: &str, next_attempt_at: Option<DateTime<Utc>>) -> Result<(), StorageError>;
    async fn fail_webhook_outbox_attempt_fenced(&self, id: Uuid, claimed_at: DateTime<Utc>, last_error: &str, next_attempt_at: Option<DateTime<Utc>>) -> Result<bool, StorageError>;
    async fn complete_webhook_outbox_claim(&self, id: Uuid, claimed_at: DateTime<Utc>) -> Result<bool, StorageError>;
    async fn recover_stale_webhook_claims(&self, stale_before: DateTime<Utc>) -> Result<u64, StorageError>;

    async fn delete_parked_webhook_outbox_before(&self, cutoff: DateTime<Utc>) -> Result<u64, StorageError>;
    async fn record_webhook_attempt(&self, attempt: &orch8_types::webhook_delivery::WebhookDeliveryAttempt) -> Result<(), StorageError>;
    async fn list_webhook_deliveries(&self, filter: &orch8_types::webhook_delivery::DeliveryFilter, limit: u32) -> Result<Vec<orch8_types::webhook_delivery::WebhookDeliverySummary>, StorageError>;
    async fn get_webhook_delivery_attempts(&self, delivery_id: Uuid) -> Result<Vec<orch8_types::webhook_delivery::WebhookDeliveryAttempt>, StorageError>;
    async fn delete_webhook_attempts_before(&self, cutoff: chrono::DateTime<chrono::Utc>) -> Result<u64, StorageError>;
    async fn create_queue_routing_rule(&self, rule: &orch8_types::queue_routing::QueueRoutingRule) -> Result<(), StorageError>;
    async fn list_queue_routing_rules(&self, tenant_id: Option<&orch8_types::ids::TenantId>, handler_name: Option<&str>) -> Result<Vec<orch8_types::queue_routing::QueueRoutingRule>, StorageError>;
    async fn get_queue_routing_rule(&self, id: Uuid) -> Result<Option<orch8_types::queue_routing::QueueRoutingRule>, StorageError>;
    async fn delete_queue_routing_rule(&self, id: Uuid) -> Result<(), StorageError>;
    async fn enqueue_worker_command(&self, command: &orch8_types::worker::WorkerCommand) -> Result<(), StorageError>;
    async fn list_worker_commands(&self, worker_id: &str) -> Result<Vec<orch8_types::worker::WorkerCommand>, StorageError>;
    async fn list_scoped_worker_commands(&self, worker_id: &str, tenant_id: &str) -> Result<Vec<orch8_types::worker::WorkerCommand>, StorageError>;
    async fn delete_worker_command(&self, id: Uuid) -> Result<(), StorageError>;
    async fn list_worker_version_rollouts(&self, tenant_id: Option<&str>) -> Result<Vec<orch8_types::worker::WorkerVersionRollout>, StorageError>;
    async fn stage_worker_version_pin(&self, tenant_id: &str, handler_name: &str, min_version: &str) -> Result<orch8_types::worker::WorkerVersionRollout, StorageError>;
    async fn change_worker_version_rollout(&self, tenant_id: &str, handler_name: &str, revision: uuid::Uuid, action: orch8_types::worker::WorkerVersionRolloutAction) -> Result<Option<orch8_types::worker::WorkerVersionRollout>, StorageError>;
    async fn placement_queue_evidence(&self, tenant_id: &orch8_types::ids::TenantId) -> Result<Vec<orch8_types::placement::PlacementQueueEvidence>, StorageError>;

    async fn upsert_worker_version_pin(&self, pin: &orch8_types::worker::WorkerVersionPin) -> Result<(), StorageError>;
    async fn get_worker_version_pin(&self, tenant_id: &str, handler_name: &str) -> Result<Option<orch8_types::worker::WorkerVersionPin>, StorageError>;
    async fn list_worker_version_pins(&self, tenant_id: Option<&str>) -> Result<Vec<orch8_types::worker::WorkerVersionPin>, StorageError>;
    async fn delete_worker_version_pin(&self, tenant_id: &str, handler_name: &str) -> Result<(), StorageError>;
    async fn upsert_queue_dispatch(&self, config: &orch8_types::queue_dispatch::QueueDispatchConfig) -> Result<(), StorageError> {
        let encrypted = self.encrypt_queue_dispatch(config)?;
        self.inner.upsert_queue_dispatch(&encrypted).await
    }
    async fn set_queue_dispatch(&self, config: &orch8_types::queue_dispatch::QueueDispatchConfig, preserve_secret: bool) -> Result<orch8_types::queue_dispatch::QueueDispatchConfig, StorageError> {
        let encrypted = self.encrypt_queue_dispatch(config)?;
        let stored = self.inner.set_queue_dispatch(&encrypted, preserve_secret).await?;
        self.decrypt_queue_dispatch(stored)
    }
    async fn get_queue_dispatch(&self, tenant_id: &str, queue_name: &str) -> Result<Option<orch8_types::queue_dispatch::QueueDispatchConfig>, StorageError> {
        self.inner
            .get_queue_dispatch(tenant_id, queue_name)
            .await?
            .map(|config| self.decrypt_queue_dispatch(config))
            .transpose()
    }
    async fn get_queue_dispatch_metadata(&self, tenant_id: &str, queue_name: &str) -> Result<Option<orch8_types::queue_dispatch::QueueDispatchConfig>, StorageError>;
    async fn review_queue_dispatch(&self, tenant_id: &str, queue_name: &str) -> Result<Option<(orch8_types::queue_dispatch::QueueDispatchConfig, String)>, StorageError>;
    async fn delete_reviewed_queue_dispatch(&self, tenant_id: &str, queue_name: &str, expected_revision: &str) -> Result<bool, StorageError>;
    async fn set_reviewed_queue_dispatch(&self, config: &orch8_types::queue_dispatch::QueueDispatchConfig, preserve_secret: bool, expected_revision: Option<&str>) -> Result<Option<orch8_types::queue_dispatch::QueueDispatchConfig>, StorageError> {
        let encrypted = self.encrypt_queue_dispatch(config)?;
        self.inner.set_reviewed_queue_dispatch(&encrypted, preserve_secret, expected_revision).await
    }
    async fn list_queue_dispatch(&self, tenant_id: Option<&str>) -> Result<Vec<orch8_types::queue_dispatch::QueueDispatchConfig>, StorageError>;
    async fn delete_queue_dispatch(&self, tenant_id: &str, queue_name: &str) -> Result<(), StorageError>;

    // Step log messages can echo step input/output (handler errors, template
    // debug output) -- the same data class as context, so the message text
    // is encrypted at rest like other secret-bearing string columns.
    async fn append_step_logs(
        &self,
        instance_id: orch8_types::ids::InstanceId,
        block_id: &orch8_types::ids::BlockId,
        entries: &[orch8_types::step_log::StepLogEntry],
    ) -> Result<(), StorageError> {
        let encrypted: Vec<orch8_types::step_log::StepLogEntry> = entries
            .iter()
            .map(|e| {
                Ok::<_, StorageError>(orch8_types::step_log::StepLogEntry {
                    ts: e.ts,
                    level: e.level.clone(),
                    message: self.encrypt_string_field(&e.message)?,
                })
            })
            .collect::<Result<_, _>>()?;
        self.inner
            .append_step_logs(instance_id, block_id, &encrypted)
            .await
    }

    async fn list_step_logs(
        &self,
        instance_id: orch8_types::ids::InstanceId,
    ) -> Result<Vec<orch8_types::step_log::StepLog>, StorageError> {
        let mut logs = self.inner.list_step_logs(instance_id).await?;
        for l in &mut logs {
            l.message = self.decrypt_string_field(&l.message)?;
        }
        Ok(logs)
    }
    }
}

// ============================================================================
// Sub-trait 7: SchedulingStore -- pure pass-through
// ============================================================================

passthrough_impl! {
    impl crate::SchedulingStore for EncryptingStorage {
        async fn create_cron_schedule(&self, schedule: &orch8_types::cron::CronSchedule) -> Result<(), StorageError>;
        async fn import_cron_migration(&self, snapshot: &orch8_types::cron::CronMigrationSnapshot, schedule: &orch8_types::cron::CronSchedule, epoch: i64, digest: &str) -> Result<(), StorageError>;
        async fn get_cron_schedule(&self, id: Uuid) -> Result<Option<orch8_types::cron::CronSchedule>, StorageError>;
        async fn list_cron_schedules(&self, tenant_id: Option<&orch8_types::ids::TenantId>, limit: u32) -> Result<Vec<orch8_types::cron::CronSchedule>, StorageError>;
        async fn list_cron_schedules_page(&self, tenant_id: Option<&orch8_types::ids::TenantId>, before: Option<Uuid>, filter: &orch8_types::cron::CronInventoryFilter, limit: u32) -> Result<Vec<orch8_types::cron::CronSchedule>, StorageError>;
        async fn list_all_cron_schedules(&self, tenant_id: Option<&orch8_types::ids::TenantId>) -> Result<Vec<orch8_types::cron::CronSchedule>, StorageError>;
        async fn update_cron_schedule(&self, schedule: &orch8_types::cron::CronSchedule) -> Result<(), StorageError>;
        async fn delete_cron_schedule(&self, id: Uuid) -> Result<(), StorageError>;
        async fn review_cron_schedule(&self, id: Uuid) -> Result<Option<orch8_types::cron::CronSchedule>, StorageError>;
        async fn update_reviewed_cron_schedule(&self, schedule: &orch8_types::cron::CronSchedule, revision: &str) -> Result<Option<orch8_types::cron::CronSchedule>, StorageError>;
        async fn delete_reviewed_cron_schedule(&self, id: Uuid, tenant_id: &orch8_types::ids::TenantId, revision: &str) -> Result<bool, StorageError>;
        async fn claim_due_cron_schedules(&self, now: DateTime<Utc>) -> Result<Vec<orch8_types::cron::CronSchedule>, StorageError>;
        async fn advance_claimed_cron_schedule(&self, claimed: &orch8_types::cron::CronSchedule, finished_at: DateTime<Utc>, next_fire_at: DateTime<Utc>, skipped: bool) -> Result<bool, StorageError>;
        async fn update_cron_fire_times(&self, id: Uuid, last_triggered_at: DateTime<Utc>, next_fire_at: DateTime<Utc>) -> Result<(), StorageError>;
        async fn record_cron_skip(&self, id: Uuid, now: DateTime<Utc>, next_fire_at: DateTime<Utc>) -> Result<(), StorageError>;
        async fn active_instance_ids_for_cron(&self, cron_id: Uuid, limit: u32) -> Result<Vec<orch8_types::ids::InstanceId>, StorageError>;
        async fn check_rate_limit(&self, tenant_id: &orch8_types::ids::TenantId, resource_key: &orch8_types::ids::ResourceKey, now: DateTime<Utc>) -> Result<orch8_types::rate_limit::RateLimitCheck, StorageError>;
        async fn upsert_rate_limit(&self, limit: &orch8_types::rate_limit::RateLimit) -> Result<(), StorageError>;
        async fn get_placement_policies(&self, tenant_id: &orch8_types::ids::TenantId) -> Result<orch8_types::placement::PlacementPolicies, StorageError>;
        async fn put_placement_policies(&self, tenant_id: &orch8_types::ids::TenantId, policies: &orch8_types::placement::PlacementPolicies) -> Result<(), StorageError>;
        async fn upsert_rate_budget(&self, budget: &orch8_types::placement::RateBudget) -> Result<orch8_types::placement::RateBudget, StorageError>;
        async fn list_rate_budgets(&self, tenant_id: &orch8_types::ids::TenantId) -> Result<Vec<orch8_types::placement::RateBudget>, StorageError>;
        async fn get_rate_budget(&self, tenant_id: &orch8_types::ids::TenantId, key: &str) -> Result<Option<orch8_types::placement::RateBudget>, StorageError>;
        async fn change_rate_budget(&self, tenant_id: &orch8_types::ids::TenantId, key: &str, change: orch8_types::placement::RateBudgetChange, now: DateTime<Utc>) -> Result<Option<orch8_types::placement::RateBudget>, StorageError>;
        async fn delete_rate_budget(&self, tenant_id: &orch8_types::ids::TenantId, key: &str) -> Result<bool, StorageError>;
        async fn take_rate_budget_token(&self, tenant_id: &orch8_types::ids::TenantId, key: &str, now: DateTime<Utc>) -> Result<orch8_types::placement::RateBudgetCheck, StorageError>;
    }
}

// ============================================================================
// Sub-trait 8: AdminStore -- encryption on credential CRUD
// ============================================================================

passthrough_impl! {
    impl crate::AdminStore for EncryptingStorage {
    // --- Sessions ---
    async fn create_session(&self, session: &orch8_types::session::Session) -> Result<(), StorageError>;
    async fn get_session(&self, id: Uuid) -> Result<Option<orch8_types::session::Session>, StorageError>;
    async fn get_session_by_key(&self, tenant_id: &orch8_types::ids::TenantId, session_key: &str) -> Result<Option<orch8_types::session::Session>, StorageError>;
    async fn list_session_summaries(&self, tenant_id: &orch8_types::ids::TenantId, before: Option<Uuid>, search: Option<&str>, state: Option<orch8_types::session::SessionState>, limit: u32) -> Result<Vec<orch8_types::session::SessionSummary>, StorageError>;
    async fn update_session_data(&self, id: Uuid, data: &serde_json::Value) -> Result<(), StorageError>;
    async fn update_session_state(&self, id: Uuid, state: orch8_types::session::SessionState) -> Result<(), StorageError>;

    async fn list_session_execution_summaries(&self, filter: &orch8_types::session::SessionExecutionFilter<'_>) -> Result<Vec<orch8_types::session::SessionExecutionSummary>, StorageError>;

    async fn list_session_instances(
        &self,
        session_id: Uuid,
    ) -> Result<Vec<TaskInstance>, StorageError> {
        // Note: InstanceStore impl already decrypts; but AdminStore also
        // declares this method. We delegate to inner and decrypt.
        let mut instances = self.inner.list_session_instances(session_id).await?;
        self.decrypt_instances(&mut instances)?;
        Ok(instances)
    }

    // --- Plugins (pass-through) ---
    async fn create_plugin(&self, plugin: &orch8_types::plugin::PluginDef) -> Result<(), StorageError>;
    async fn get_plugin(&self, tenant_id: Option<&orch8_types::ids::TenantId>, name: &str) -> Result<Option<orch8_types::plugin::PluginDef>, StorageError>;
    async fn list_plugins(&self, tenant_id: Option<&orch8_types::ids::TenantId>) -> Result<Vec<orch8_types::plugin::PluginDef>, StorageError>;
    async fn update_plugin(&self, plugin: &orch8_types::plugin::PluginDef) -> Result<(), StorageError>;
    async fn delete_plugin(&self, name: &str) -> Result<(), StorageError>;
    async fn delete_plugin_exact(&self, tenant_id: &str, name: &str) -> Result<(), StorageError>;

    // --- Triggers (secret encrypted at rest) ---
    // `TriggerDef.secret` is the HMAC key used to authenticate inbound webhook
    // payloads; persisting it in plaintext means a DB leak lets an attacker
    // forge signed webhooks. Encrypt on write, decrypt on read — same shape as
    // credentials. Other fields are pass-through.
    async fn create_trigger(
        &self,
        trigger: &orch8_types::trigger::TriggerDef,
    ) -> Result<(), StorageError> {
        self.inner
            .create_trigger(&self.encrypt_trigger(trigger)?)
            .await
    }
    async fn get_trigger(
        &self,
        tenant_id: Option<&orch8_types::ids::TenantId>,
        slug: &str,
    ) -> Result<Option<orch8_types::trigger::TriggerDef>, StorageError> {
        let mut trigger = self.inner.get_trigger(tenant_id, slug).await?;
        if let Some(t) = trigger.as_mut() {
            self.decrypt_trigger(t)?;
        }
        Ok(trigger)
    }
    async fn list_triggers(
        &self,
        tenant_id: Option<&orch8_types::ids::TenantId>,
        limit: u32,
    ) -> Result<Vec<orch8_types::trigger::TriggerDef>, StorageError> {
        let mut triggers = self.inner.list_triggers(tenant_id, limit).await?;
        for t in &mut triggers {
            self.decrypt_trigger(t)?;
        }
        Ok(triggers)
    }
    async fn list_trigger_inventory(
        &self,
        tenant: &TenantId,
        after: Option<&str>,
        search: Option<&str>,
        limit: u32,
    ) -> Result<Vec<orch8_types::trigger::TriggerInventoryEntry>, StorageError> {
        self.inner.list_trigger_inventory(tenant, after, search, limit).await
    }

    async fn list_all_triggers(
        &self,
        tenant_id: Option<&orch8_types::ids::TenantId>,
    ) -> Result<Vec<orch8_types::trigger::TriggerDef>, StorageError> {
        let mut triggers = self.inner.list_all_triggers(tenant_id).await?;
        for trigger in &mut triggers {
            self.decrypt_trigger(trigger)?;
        }
        Ok(triggers)
    }
    async fn update_trigger(
        &self,
        trigger: &orch8_types::trigger::TriggerDef,
    ) -> Result<(), StorageError> {
        self.inner
            .update_trigger(&self.encrypt_trigger(trigger)?)
            .await
    }
    async fn update_trigger_cas(
        &self,
        trigger: &orch8_types::trigger::TriggerDef,
        expected_updated_at: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, StorageError> {
        self.inner.update_trigger_cas(&self.encrypt_trigger(trigger)?, expected_updated_at).await
    }
    async fn delete_trigger_cas(&self, trigger: &orch8_types::trigger::TriggerDef) -> Result<bool, StorageError>;

    async fn delete_trigger(&self, slug: &str) -> Result<(), StorageError>;
    async fn claim_webhook_nonce(&self, slug: &str, nonce: &str, expires_at: chrono::DateTime<chrono::Utc>) -> Result<bool, StorageError>;
    // Approval tokens, progress shares, and alert rules hold hashes and
    // credential references only -- nothing for this wrapper to encrypt.
    async fn create_approval_tokens(&self, tokens: &[orch8_types::approval_link::ApprovalActionToken]) -> Result<(), StorageError>;
    async fn get_approval_token(&self, token_hash: &str) -> Result<Option<orch8_types::approval_link::ApprovalActionToken>, StorageError>;
    async fn consume_approval_token(&self, token_hash: &str, now: chrono::DateTime<chrono::Utc>) -> Result<Option<orch8_types::approval_link::ApprovalActionToken>, StorageError>;
    async fn has_live_approval_tokens(&self, instance_id: orch8_types::ids::InstanceId, block_id: &orch8_types::ids::BlockId, channel: orch8_types::approval_link::ApprovalChannel, now: chrono::DateTime<chrono::Utc>) -> Result<bool, StorageError>;
    async fn create_progress_share(&self, share: &orch8_types::progress_share::ProgressShare) -> Result<(), StorageError>;
    async fn get_progress_share_by_hash(&self, token_hash: &str) -> Result<Option<orch8_types::progress_share::ProgressShare>, StorageError>;
    async fn list_progress_shares(&self, tenant_id: &orch8_types::ids::TenantId, instance_id: orch8_types::ids::InstanceId) -> Result<Vec<orch8_types::progress_share::ProgressShare>, StorageError>;
    async fn revoke_progress_share(&self, tenant_id: &orch8_types::ids::TenantId, instance_id: orch8_types::ids::InstanceId, share_id: uuid::Uuid, now: chrono::DateTime<chrono::Utc>) -> Result<bool, StorageError>;
    async fn create_alert_rule(&self, rule: &orch8_types::alert::AlertRule) -> Result<(), StorageError>;
    async fn get_alert_rule(&self, tenant_id: Option<&orch8_types::ids::TenantId>, id: uuid::Uuid) -> Result<Option<orch8_types::alert::AlertRule>, StorageError>;
    async fn list_alert_rules(&self, tenant_id: Option<&orch8_types::ids::TenantId>, limit: u32) -> Result<Vec<orch8_types::alert::AlertRule>, StorageError>;
    async fn list_all_alert_rules(&self, tenant_id: Option<&orch8_types::ids::TenantId>) -> Result<Vec<orch8_types::alert::AlertRule>, StorageError>;
    async fn update_alert_rule(&self, rule: &orch8_types::alert::AlertRule) -> Result<bool, StorageError>;
    async fn delete_alert_rule(&self, tenant_id: &orch8_types::ids::TenantId, id: uuid::Uuid) -> Result<bool, StorageError>;
    async fn get_alert_rule_state(&self, rule_id: uuid::Uuid) -> Result<Option<orch8_types::alert::AlertRuleState>, StorageError>;
    async fn cas_alert_rule_state(&self, state: &orch8_types::alert::AlertRuleState, expected_version: i64) -> Result<bool, StorageError>;
    async fn get_trigger_poll_state(&self, slug: &str) -> Result<Option<orch8_types::trigger::TriggerPollState>, StorageError>;
    async fn upsert_trigger_poll_state(&self, state: &orch8_types::trigger::TriggerPollState) -> Result<(), StorageError>;
    async fn try_acquire_trigger_poll_lease(&self, slug: &str, owner: &str, now: chrono::DateTime<chrono::Utc>, lease_until: chrono::DateTime<chrono::Utc>) -> Result<bool, StorageError>;

    // --- Credentials (with encryption) ---
    async fn create_credential(
        &self,
        credential: &orch8_types::credential::CredentialDef,
    ) -> Result<(), StorageError> {
        let encrypted = self.encrypt_credential(credential)?;
        self.inner.create_credential(&encrypted).await
    }

    async fn get_credential(
        &self,
        tenant_id: Option<&orch8_types::ids::TenantId>,
        id: &str,
    ) -> Result<Option<orch8_types::credential::CredentialDef>, StorageError> {
        let mut cred = self.inner.get_credential(tenant_id, id).await?;
        if let Some(ref mut c) = cred {
            self.decrypt_credential(c)?;
        }
        Ok(cred)
    }

    async fn get_credential_for_claim(
        &self, instance_id: orch8_types::ids::InstanceId,
        tenant_id: &orch8_types::ids::TenantId, token: chrono::DateTime<chrono::Utc>, id: &str,
    ) -> Result<crate::ClaimedRead<Option<orch8_types::credential::CredentialDef>>, StorageError> {
        let mut result = self.inner.get_credential_for_claim(instance_id, tenant_id, token, id).await?;
        if let crate::ClaimedRead::Value(Some(credential)) = &mut result {
            self.decrypt_credential(credential)?;
        }
        Ok(result)
    }

    async fn credential_inventory_page(
        &self,
        tenant_id: Option<&TenantId>,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<orch8_types::credential::CredentialInventoryEntry>, StorageError> {
        self.inner
            .credential_inventory_page(tenant_id, after, limit)
            .await
    }

    async fn list_all_credentials(
        &self,
        tenant_id: Option<&orch8_types::ids::TenantId>,
    ) -> Result<Vec<orch8_types::credential::CredentialDef>, StorageError> {
        let mut creds = self.inner.list_all_credentials(tenant_id).await?;
        for c in &mut creds {
            self.decrypt_credential(c)?;
        }
        Ok(creds)
    }

    async fn list_credentials(
        &self,
        tenant_id: Option<&orch8_types::ids::TenantId>,
        limit: u32,
    ) -> Result<Vec<orch8_types::credential::CredentialDef>, StorageError> {
        let mut creds = self.inner.list_credentials(tenant_id, limit).await?;
        for c in &mut creds {
            self.decrypt_credential(c)?;
        }
        Ok(creds)
    }

    async fn update_credential(
        &self,
        credential: &orch8_types::credential::CredentialDef,
    ) -> Result<(), StorageError> {
        let encrypted = self.encrypt_credential(credential)?;
        self.inner.update_credential(&encrypted).await
    }

    async fn update_credential_cas(
        &self,
        credential: &orch8_types::credential::CredentialDef,
        expected_updated_at: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool, StorageError> {
        let encrypted = self.encrypt_credential(credential)?;
        self.inner
            .update_credential_cas(&encrypted, expected_updated_at)
            .await
    }

    async fn claim_credential_refresh(&self, id: &str, now: chrono::DateTime<chrono::Utc>, lease_until: chrono::DateTime<chrono::Utc>) -> Result<bool, StorageError>;

    async fn record_credential_refresh_failure(&self, id: &str, now: chrono::DateTime<chrono::Utc>, backoff: fn(u32) -> chrono::TimeDelta) -> Result<u32, StorageError>;

    async fn reset_credential_refresh_failures(&self, id: &str) -> Result<(), StorageError>;

    async fn delete_credential(&self, id: &str) -> Result<(), StorageError>;

    async fn list_credentials_due_for_refresh(
        &self,
        threshold: std::time::Duration,
    ) -> Result<Vec<orch8_types::credential::CredentialDef>, StorageError> {
        let mut creds = self
            .inner
            .list_credentials_due_for_refresh(threshold)
            .await?;
        for c in &mut creds {
            self.decrypt_credential(c)?;
        }
        Ok(creds)
    }

    // --- API keys (pass-through: records hold only a SHA-256 hash, no secret) ---
    async fn create_api_key(&self, key: &orch8_types::api_key::ApiKeyRecord) -> Result<(), StorageError>;
    async fn lookup_api_key_by_hash(&self, key_hash: &str) -> Result<Option<orch8_types::api_key::ApiKeyRecord>, StorageError>;
    async fn list_api_keys(&self, tenant_id: &orch8_types::ids::TenantId) -> Result<Vec<orch8_types::api_key::ApiKeyRecord>, StorageError>;
    async fn get_api_key_metadata(&self, tenant_id: &orch8_types::ids::TenantId, id: &str) -> Result<Option<orch8_types::api_key::ApiKeyMetadata>, StorageError>;
    async fn api_key_inventory_page(&self, tenant_id: &orch8_types::ids::TenantId, after: Option<&str>, limit: u32) -> Result<Vec<orch8_types::api_key::ApiKeyMetadata>, StorageError>;
    async fn revoke_tenant_api_key(&self, tenant_id: &orch8_types::ids::TenantId, id: &str) -> Result<bool, StorageError>;
    async fn revoke_api_key(&self, id: &str) -> Result<bool, StorageError>;
    async fn touch_api_key(&self, id: &str, at: chrono::DateTime<chrono::Utc>) -> Result<(), StorageError>;

    // --- Cluster (pass-through) ---
    async fn register_node(&self, node: &orch8_types::cluster::ClusterNode) -> Result<(), StorageError>;
    async fn heartbeat_node(&self, node_id: Uuid) -> Result<(), StorageError>;
    async fn record_wasm_revision_ready(&self, node: Uuid, revision: orch8_types::ids::SequenceId, ready_until: chrono::DateTime<chrono::Utc>) -> Result<(), StorageError>;
    async fn list_wasm_ready_nodes(&self, revision: orch8_types::ids::SequenceId, now: chrono::DateTime<chrono::Utc>) -> Result<Vec<Uuid>, StorageError>;
    async fn list_wasm_executor_readiness(&self, revision: orch8_types::ids::SequenceId, now: chrono::DateTime<chrono::Utc>) -> Result<Vec<crate::WasmExecutorReadiness>, StorageError>;
    async fn drain_node(&self, node_id: Uuid) -> Result<(), StorageError>;
    async fn deregister_node(&self, node_id: Uuid) -> Result<(), StorageError>;
    async fn list_nodes(&self) -> Result<Vec<orch8_types::cluster::ClusterNode>, StorageError>;
    async fn should_drain(&self, node_id: Uuid) -> Result<bool, StorageError>;
    async fn reap_stale_nodes(&self, stale_threshold: std::time::Duration) -> Result<u64, StorageError>;

    // --- Circuit Breakers (pass-through) ---
    async fn upsert_circuit_breaker(&self, state: &orch8_types::circuit_breaker::CircuitBreakerState) -> Result<(), StorageError>;
    async fn list_open_circuit_breakers(&self) -> Result<Vec<orch8_types::circuit_breaker::CircuitBreakerState>, StorageError>;
    async fn delete_circuit_breaker(&self, tenant_id: &orch8_types::ids::TenantId, handler: &str) -> Result<(), StorageError>;

    // --- Audit Log (pass-through) ---
    async fn append_audit_log(&self, entry: &orch8_types::audit::AuditLogEntry) -> Result<(), StorageError>;
    async fn get_bounded_workbench_events(&self, instance: InstanceId, tenant: &orch8_types::ids::TenantId, after: Option<crate::workbench::EventKey>, limit: u32) -> Result<Option<Vec<crate::workbench::EventRow>>, StorageError>;
    async fn list_audit_log(&self, instance_id: InstanceId, limit: u32) -> Result<Vec<orch8_types::audit::AuditLogEntry>, StorageError>;
    async fn list_audit_log_by_tenant(&self, tenant_id: &orch8_types::ids::TenantId, limit: u32) -> Result<Vec<orch8_types::audit::AuditLogEntry>, StorageError>;
    async fn list_tenant_changes(&self, tenant_id: &orch8_types::ids::TenantId, after: Option<orch8_types::audit::ChangeCursor>, limit: u32) -> Result<Vec<orch8_types::audit::AuditLogEntry>, StorageError>;

    // --- Rollback policies (pass-through) ---
    async fn create_rollback_policy(&self, tenant_id: &str, sequence_name: &str, error_rate_threshold: f64, time_window_secs: i32, cooldown_secs: Option<i32>, confirmation_window_secs: Option<i32>, webhook_url: Option<&str>) -> Result<(), StorageError>;
    async fn save_rollback_policy(&self, tenant_id: &str, sequence_name: &str, update: crate::RollbackPolicyUpdate<'_>) -> Result<orch8_types::rollback::RollbackPolicy, StorageError>;
    async fn get_rollback_policy(&self, tenant_id: &str, sequence_name: &str) -> Result<Option<orch8_types::rollback::RollbackPolicy>, StorageError>;
    async fn list_rollback_policies(&self, tenant_id: Option<&str>, limit: u32) -> Result<Vec<orch8_types::rollback::RollbackPolicy>, StorageError>;
    async fn delete_rollback_policy(&self, tenant_id: &str, sequence_name: &str) -> Result<(), StorageError>;
    async fn record_rollback(&self, tenant_id: &str, sequence_name: &str, error_rate: f64, threshold: f64, reason: &str) -> Result<(), StorageError>;
    async fn query_error_rate(&self, tenant_id: &str, sequence_name: &str, window_secs: i64) -> Result<Option<f64>, StorageError>;
    async fn query_error_stats(&self, tenant_id: &str, sequence_name: &str, window_secs: i64) -> Result<(i64, i64), StorageError>;
    async fn set_rollback_min_samples(&self, tenant_id: &str, sequence_name: &str, min_samples: i32) -> Result<(), StorageError>;
    async fn list_rollback_history(&self, tenant_id: Option<&str>, sequence_name: Option<&str>, limit: u32) -> Result<Vec<orch8_types::rollback::RollbackHistory>, StorageError>;

    // --- Health (pass-through) ---
    async fn ping(&self) -> Result<(), StorageError>;
    }
}

// ============================================================================
// Sub-trait 9: TelemetryStore -- pure pass-through. The decorator does not
// persist telemetry itself; delegating to the inner backend rather than
// relying on the trait's default no-op impls avoids silently discarding the
// inner backend's real implementation.
// ============================================================================

passthrough_impl! {
    impl crate::TelemetryStore for EncryptingStorage {
        async fn telemetry_dashboard_coverage(&self) -> Result<Option<crate::TelemetryDashboardCoverage>, StorageError>;
        async fn ingest_telemetry_event(&self, event_type: &str, payload: &str, device_id: &str, os_name: &str, os_version: &str, app_version: &str, sdk_version: &str, tenant_id: &str, created_at: DateTime<Utc>) -> Result<(), StorageError>;
        async fn ingest_telemetry_events_batch(&self, events: &[crate::TelemetryEvent]) -> Result<u64, StorageError>;
        async fn ingest_telemetry_error(&self, error_type: &str, message: &str, stack_trace: Option<&str>, device_id: &str, os_name: &str, os_version: &str, app_version: &str, sdk_version: &str, tenant_id: &str, instance_id: Option<&str>, sequence_name: Option<&str>) -> Result<(), StorageError>;
        async fn query_telemetry_dashboard(&self, query_type: &str, tenant_id: &str, start: DateTime<Utc>, end: DateTime<Utc>) -> Result<Vec<(String, i64)>, StorageError>;
        async fn delete_old_telemetry_events(&self, older_than: DateTime<Utc>, limit: u32) -> Result<u64, StorageError>;
        async fn record_usage_event(&self, event: &crate::UsageEvent) -> Result<(), StorageError>;
        async fn query_usage(&self, tenant_id: &str, start: DateTime<Utc>, end: DateTime<Utc>) -> Result<Vec<crate::UsageAggregate>, StorageError>;
        async fn query_instance_usage_totals(&self, instance_id: InstanceId) -> Result<(i64, i64), StorageError>;
    }
}

// ============================================================================
// Sub-trait 10: ResourceStore -- pure pass-through
// ============================================================================

passthrough_impl! {
    impl crate::ResourceStore for EncryptingStorage {
    // --- Artifacts ---
    // Artifact bytes are encrypted at rest (AES-256-GCM) in this wrapper before
    // they reach the object store, so blobs get the same protection as context
    // and credentials — independent of bucket-level SSE (which may be off, or
    // absent entirely on the local-filesystem backend).
    //
    // Encrypted blobs are framed with [`ARTIFACT_ENC_MAGIC`] so reads are
    // self-describing: a blob written *before* encryption was enabled (no magic)
    // is returned as-is rather than failing to decrypt. This makes turning the
    // encryption key on non-destructive for any pre-existing plaintext blobs.
    fn artifacts_enabled(&self) -> bool {
        self.inner.artifacts_enabled()
    }

    async fn put_artifact(
        &self,
        instance_id: InstanceId,
        content_type: &str,
        bytes: bytes::Bytes,
    ) -> Result<orch8_types::artifact::ArtifactRef, StorageError> {
        let plaintext_len = bytes.len() as u64;
        let ciphertext = self
            .encryptor
            .encrypt_bytes(&bytes)
            .map_err(|e| StorageError::Backend(format!("artifact encrypt: {e}")))?;
        let mut framed = Vec::with_capacity(ARTIFACT_ENC_MAGIC.len() + ciphertext.len());
        framed.extend_from_slice(ARTIFACT_ENC_MAGIC);
        framed.extend_from_slice(&ciphertext);
        let mut aref = self
            .inner
            .put_artifact(instance_id, content_type, bytes::Bytes::from(framed))
            .await?;
        // Report the *plaintext* size, not the on-disk ciphertext size, so the
        // ref the caller sees matches the bytes they put in.
        aref.size = plaintext_len;
        Ok(aref)
    }
    async fn put_artifact_with_id(
        &self,
        instance_id: InstanceId,
        artifact_id: Uuid,
        content_type: &str,
        bytes: bytes::Bytes,
    ) -> Result<orch8_types::artifact::ArtifactRef, StorageError> {
        let key = format!("{instance_id}/{artifact_id}");
        if let Some(existing) = self.get_artifact(&key).await? {
            if existing != bytes {
                return Err(StorageError::Conflict(format!(
                    "artifact upload id {artifact_id} already contains different bytes"
                )));
            }
            return Ok(orch8_types::artifact::ArtifactRef {
                id: artifact_id.to_string(),
                instance_id: instance_id.to_string(),
                key: key.clone(),
                content_type: content_type.to_string(),
                size: bytes.len() as u64,
                uri: format!("artifact://{key}"),
            });
        }
        let plaintext_len = bytes.len() as u64;
        let ciphertext = self
            .encryptor
            .encrypt_bytes(&bytes)
            .map_err(|e| StorageError::Backend(format!("artifact encrypt: {e}")))?;
        let mut framed = Vec::with_capacity(ARTIFACT_ENC_MAGIC.len() + ciphertext.len());
        framed.extend_from_slice(ARTIFACT_ENC_MAGIC);
        framed.extend_from_slice(&ciphertext);
        match self
            .inner
            .put_artifact_with_id(
                instance_id,
                artifact_id,
                content_type,
                bytes::Bytes::from(framed),
            )
            .await
        {
            Ok(mut artifact) => {
                artifact.size = plaintext_len;
                Ok(artifact)
            }
            Err(StorageError::Conflict(_)) => {
                let existing = self.get_artifact(&key).await?.ok_or_else(|| {
                    StorageError::Conflict(format!("artifact upload id {artifact_id} raced"))
                })?;
                if existing != bytes {
                    return Err(StorageError::Conflict(format!(
                        "artifact upload id {artifact_id} already contains different bytes"
                    )));
                }
                Ok(orch8_types::artifact::ArtifactRef {
                    id: artifact_id.to_string(),
                    instance_id: instance_id.to_string(),
                    key: key.clone(),
                    content_type: content_type.to_string(),
                    size: plaintext_len,
                    uri: format!("artifact://{key}"),
                })
            }
            Err(error) => Err(error),
        }
    }
    async fn get_artifact(&self, key: &str) -> Result<Option<Vec<u8>>, StorageError> {
        match self.inner.get_artifact(key).await? {
            Some(blob) => match blob.strip_prefix(ARTIFACT_ENC_MAGIC) {
                // Encrypted by this wrapper → decrypt.
                Some(ciphertext) => {
                    let plain = self
                        .encryptor
                        .decrypt_bytes(ciphertext)
                        .map_err(|e| StorageError::Backend(format!("artifact decrypt: {e}")))?;
                    Ok(Some(plain))
                }
                // No magic → stored before encryption was enabled; return as-is.
                None => Ok(Some(blob)),
            },
            None => Ok(None),
        }
    }

    // Module objects carry an externally verifiable content address over the
    // binary itself, independently of the framing used for run attachments.
    async fn put_shared_wasm_module(&self, tenant: &str, digest: &orch8_types::plugin::WasmArtifactDigest, bytes: bytes::Bytes) -> Result<(), StorageError>;
    async fn get_shared_wasm_module(&self, tenant: &str, digest: &orch8_types::plugin::WasmArtifactDigest, limit: u64) -> Result<Option<bytes::Bytes>, StorageError>;
    async fn collect_unused_wasm_modules(&self, tenant: &orch8_types::ids::TenantId, before: chrono::DateTime<chrono::Utc>, limit: u32, apply: bool) -> Result<Vec<String>, StorageError>;
    async fn delete_artifact(&self, key: &str) -> Result<(), StorageError>;
    async fn list_artifacts(&self, instance_id: InstanceId) -> Result<Vec<orch8_types::artifact::ArtifactMeta>, StorageError>;
    // Artifact deletion needs no crypto (delete-by-key is opaque), so delegate
    // straight to the inner backend. Explicit override rather than inheriting
    // the trait's provided method, to keep decorator coverage exhaustive.
    async fn delete_instance_artifacts(&self, instance_id: InstanceId) -> Result<u64, StorageError>;
    async fn list_artifact_gc_candidates(&self, cutoff: chrono::DateTime<chrono::Utc>, limit: u32) -> Result<Vec<InstanceId>, StorageError>;
    async fn mark_artifacts_gced(&self, instance_id: InstanceId) -> Result<(), StorageError>;
    // No field on `TaskInstance`/`StepLog`/`AuditLogEntry` survives outside
    // `context.data` (already handled elsewhere) once the row is deleted, so
    // this is a pure pass-through -- nothing here to encrypt or decrypt.
    async fn delete_terminal_instances(&self, cutoff: chrono::DateTime<chrono::Utc>, limit: u32) -> Result<u64, StorageError>;
    async fn list_instance_gc_candidates(&self, cutoff: chrono::DateTime<chrono::Utc>, limit: u32) -> Result<Vec<InstanceId>, StorageError>;
    async fn purge_terminal_instances(&self, ids: &[InstanceId]) -> Result<u64, StorageError>;
    async fn delete_expired_auxiliary(&self, retention: &crate::AuxiliaryRetention, limit: u32) -> Result<u64, StorageError>;
    async fn compact_storage(&self) -> Result<(), StorageError>;

    // --- Instance KV State ---
    // Holds step-handler-defined state, including the agent step's
    // `__agent__:{block_id}` conversation-history checkpoint -- same data
    // class as `context.data`.
    async fn list_instance_kv_page(&self, instance: InstanceId, after: Option<&str>, limit: u32) -> Result<Vec<crate::restore::InstanceKvEntry>, StorageError> {
        let mut entries = self.inner.list_instance_kv_page(instance, after, limit).await?;
        for entry in &mut entries {
            entry.value = self.decrypt_json_value(&entry.value)?;
        }
        Ok(entries)
    }

    async fn set_instance_kv_expiring(&self, instance: InstanceId, key: &str, value: &serde_json::Value, expires_at: DateTime<Utc>) -> Result<(), StorageError> {
        let value = self.encrypt_json_value(value)?;
        self.inner.set_instance_kv_expiring(instance, key, &value, expires_at).await
    }

    async fn set_instance_kv(
        &self,
        instance_id: InstanceId,
        key: &str,
        value: &serde_json::Value,
    ) -> Result<(), StorageError> {
        let encrypted = self.encrypt_json_value(value)?;
        self.inner
            .set_instance_kv(instance_id, key, &encrypted)
            .await
    }
    async fn set_instance_kv_claimed(&self, instance_id: InstanceId, key: &str, value: &serde_json::Value, claim_token: chrono::DateTime<chrono::Utc>) -> Result<bool, StorageError> {
        let encrypted = self.encrypt_json_value(value)?;
        self.inner.set_instance_kv_claimed(instance_id, key, &encrypted, claim_token).await
    }
    async fn get_instance_kv_claimed(&self, instance_id: InstanceId, tenant: &TenantId, key: &str, claim_token: DateTime<Utc>) -> Result<crate::ClaimedRead<Option<serde_json::Value>>, StorageError> {
        match self.inner.get_instance_kv_claimed(instance_id, tenant, key, claim_token).await? {
            crate::ClaimedRead::Value(Some(value)) => Ok(crate::ClaimedRead::Value(Some(self.decrypt_json_value(&value)?))),
            other => Ok(other),
        }
    }
    async fn get_instance_kv(
        &self,
        instance_id: InstanceId,
        key: &str,
    ) -> Result<Option<serde_json::Value>, StorageError> {
        match self.inner.get_instance_kv(instance_id, key).await? {
            Some(v) => Ok(Some(self.decrypt_json_value(&v)?)),
            None => Ok(None),
        }
    }
    async fn get_all_instance_kv(
        &self,
        instance_id: InstanceId,
    ) -> Result<std::collections::HashMap<String, serde_json::Value>, StorageError> {
        let raw = self.inner.get_all_instance_kv(instance_id).await?;
        raw.into_iter()
            .map(|(k, v)| self.decrypt_json_value(&v).map(|dv| (k, dv)))
            .collect()
    }
    async fn delete_instance_kv_claimed(&self, instance_id: InstanceId, key: &str, claim_token: chrono::DateTime<chrono::Utc>) -> Result<bool, StorageError>;
    async fn delete_instance_kv(&self, instance_id: InstanceId, key: &str) -> Result<(), StorageError>;
    async fn delete_instance_kv_batch(&self, instance_id: InstanceId, keys: &[String]) -> Result<(), StorageError>;

    async fn set_shared_knowledge(
        &self,
        tenant_id: &str,
        namespace: &str,
        key: &str,
        value: &serde_json::Value,
    ) -> Result<(), StorageError> {
        let encrypted = self.encrypt_json_value(value)?;
        self.inner
            .set_shared_knowledge(tenant_id, namespace, key, &encrypted)
            .await
    }
    async fn list_shared_knowledge(
        &self,
        tenant_id: &str,
        namespace: &str,
        limit: u32,
    ) -> Result<std::collections::HashMap<String, serde_json::Value>, StorageError> {
        let raw = self
            .inner
            .list_shared_knowledge(tenant_id, namespace, limit)
            .await?;
        raw.into_iter()
            .map(|(key, value)| self.decrypt_json_value(&value).map(|value| (key, value)))
            .collect()
    }
    async fn get_shared_knowledge(
        &self,
        tenant_id: &str,
        namespace: &str,
        key: &str,
    ) -> Result<Option<serde_json::Value>, StorageError> {
        match self
            .inner
            .get_shared_knowledge(tenant_id, namespace, key)
            .await?
        {
            Some(value) => Ok(Some(self.decrypt_json_value(&value)?)),
            None => Ok(None),
        }
    }
    async fn delete_shared_knowledge(
        &self,
        tenant_id: &str,
        namespace: &str,
        key: &str,
    ) -> Result<(), StorageError>;
    async fn delete_shared_knowledge_batch(
        &self,
        tenant_id: &str,
        namespace: &str,
        keys: &[String],
    ) -> Result<(), StorageError>;

    // --- Externalized State ---
    // Payloads pulled out of `context.data` by the externalization path carry
    // the same data class as inline context, so they get the same at-rest
    // protection here rather than landing in `externalized_state` as
    // plaintext.
    async fn save_externalized_state(
        &self,
        instance_id: InstanceId,
        ref_key: &str,
        payload: &serde_json::Value,
    ) -> Result<(), StorageError> {
        let encrypted = self.seal_externalized(instance_id, ref_key, payload).await?;
        self.inner
            .save_externalized_state(instance_id, ref_key, &encrypted)
            .await
    }
    async fn save_externalized_state_claimed(&self, instance_id: InstanceId, ref_key: &str, payload: &serde_json::Value, claim_token: chrono::DateTime<chrono::Utc>) -> Result<bool, StorageError> {
        let encrypted = self.seal_externalized(instance_id, ref_key, payload).await?;
        self.inner.save_externalized_state_claimed(instance_id, ref_key, &encrypted, claim_token).await
    }
    async fn list_externalized_entries(&self, instance_id: InstanceId, after: Option<&str>, limit: u32)
        -> Result<Vec<crate::externalizing::ExternalizedEntry>, StorageError> {
        let mut entries = self.inner.list_externalized_entries(instance_id, after, limit).await?;
        for entry in &mut entries {
            entry.payload = self.open_externalized(instance_id, &entry.ref_key, &entry.payload).await?;
        }
        Ok(entries)
    }
    async fn restore_externalized_entry(&self, entry: &crate::externalizing::ExternalizedEntry) -> Result<(), StorageError> {
        let mut sealed = entry.clone();
        sealed.payload = self.seal_externalized(entry.instance_id, &entry.ref_key, &entry.payload).await?;
        self.inner.restore_externalized_entry(&sealed).await
    }
    async fn get_externalized_state(
        &self,
        instance_id: InstanceId,
        ref_key: &str,
    ) -> Result<Option<serde_json::Value>, StorageError> {
        match self.inner.get_externalized_state(instance_id, ref_key).await? {
            Some(v) => Ok(Some(self.open_externalized(instance_id, ref_key, &v).await?)),
            None => Ok(None),
        }
    }
    async fn delete_externalized_state(&self, ref_key: &str) -> Result<(), StorageError>;

    async fn batch_save_externalized_state(
        &self,
        instance_id: InstanceId,
        entries: &[(String, serde_json::Value)],
    ) -> Result<(), StorageError> {
        let mut encrypted: Vec<(String, serde_json::Value)> = Vec::with_capacity(entries.len());
        for (k, v) in entries {
            encrypted.push((k.clone(), self.seal_externalized(instance_id, k, v).await?));
        }
        crate::ResourceStore::batch_save_externalized_state(&*self.inner, instance_id, &encrypted)
            .await
    }
    async fn batch_get_externalized_state(
        &self,
        refs: &[(InstanceId, String)],
    ) -> Result<std::collections::HashMap<(InstanceId, String), serde_json::Value>, StorageError>
    {
        let raw = self.inner.batch_get_externalized_state(refs).await?;
        let mut out = std::collections::HashMap::with_capacity(raw.len());
        for ((instance_id, ref_key), stored) in raw {
            let value = self.open_externalized(instance_id, &ref_key, &stored).await?;
            out.insert((instance_id, ref_key), value);
        }
        Ok(out)
    }
    async fn delete_expired_externalized_state(&self, limit: u32) -> Result<u64, StorageError>;

    // --- Resource Pools (pass-through) ---
    async fn create_resource_pool(&self, pool: &orch8_types::pool::ResourcePool) -> Result<(), StorageError>;
    async fn get_resource_pool(&self, id: Uuid) -> Result<Option<orch8_types::pool::ResourcePool>, StorageError>;
    async fn list_resource_pools(&self, tenant_id: &orch8_types::ids::TenantId) -> Result<Vec<orch8_types::pool::ResourcePool>, StorageError>;
    async fn update_pool_round_robin_index(&self, pool_id: Uuid, index: u32) -> Result<(), StorageError>;
    async fn delete_resource_pool(&self, id: Uuid) -> Result<(), StorageError>;
    async fn add_pool_resource(&self, resource: &orch8_types::pool::PoolResource) -> Result<(), StorageError>;
    async fn list_pool_resources(&self, pool_id: Uuid) -> Result<Vec<orch8_types::pool::PoolResource>, StorageError>;
    async fn update_pool_resource(&self, resource: &orch8_types::pool::PoolResource) -> Result<(), StorageError>;
    async fn delete_pool_resource(&self, id: Uuid) -> Result<(), StorageError>;
    async fn increment_resource_usage(&self, resource_id: Uuid, today: chrono::NaiveDate) -> Result<(), StorageError>;

    // --- Checkpoints ---
    // `checkpoint_data` holds a snapshot of execution state including agent
    // message history -- the same data class as `context.data`.
    async fn save_checkpoint(
        &self,
        checkpoint: &orch8_types::checkpoint::Checkpoint,
    ) -> Result<(), StorageError> {
        if FieldEncryptor::is_encrypted(&checkpoint.checkpoint_data) {
            return self.inner.save_checkpoint(checkpoint).await;
        }
        let mut cp = checkpoint.clone();
        cp.checkpoint_data = self.encrypt_json_value(&cp.checkpoint_data)?;
        self.inner.save_checkpoint(&cp).await
    }
    async fn save_checkpoint_at_epoch(&self, tenant: &TenantId, expected_epoch: u64, checkpoint: &orch8_types::checkpoint::Checkpoint) -> Result<bool, StorageError> {
        let mut cp = checkpoint.clone();
        cp.checkpoint_data = self.encrypt_json_value(&cp.checkpoint_data)?;
        self.inner.save_checkpoint_at_epoch(tenant, expected_epoch, &cp).await
    }
    async fn prune_checkpoints_at_epoch(&self, tenant: &TenantId, instance_id: InstanceId, expected_epoch: u64, keep: u32) -> Result<Option<u64>, StorageError>;
    async fn get_latest_checkpoint(
        &self,
        instance_id: InstanceId,
    ) -> Result<Option<orch8_types::checkpoint::Checkpoint>, StorageError> {
        let mut cp = self.inner.get_latest_checkpoint(instance_id).await?;
        if let Some(ref mut c) = cp {
            c.checkpoint_data = self.decrypt_json_value(&c.checkpoint_data)?;
        }
        Ok(cp)
    }
    async fn get_checkpoint(
        &self,
        instance_id: InstanceId,
        checkpoint_id: Uuid,
    ) -> Result<Option<orch8_types::checkpoint::Checkpoint>, StorageError> {
        let mut checkpoint = self.inner.get_checkpoint(instance_id, checkpoint_id).await?;
        if let Some(row) = &mut checkpoint {
            row.checkpoint_data = self.decrypt_json_value(&row.checkpoint_data)?;
        }
        Ok(checkpoint)
    }
    async fn list_checkpoints(
        &self,
        instance_id: InstanceId,
        limit: u32,
    ) -> Result<Vec<orch8_types::checkpoint::Checkpoint>, StorageError> {
        let mut cps = self.inner.list_checkpoints(instance_id, limit).await?;
        for c in &mut cps {
            c.checkpoint_data = self.decrypt_json_value(&c.checkpoint_data)?;
        }
        Ok(cps)
    }
    async fn list_checkpoint_page(
        &self,
        instance_id: InstanceId,
        after: Option<Uuid>,
        limit: u32,
    ) -> Result<Vec<orch8_types::checkpoint::Checkpoint>, StorageError> {
        let mut checkpoints = self.inner.list_checkpoint_page(instance_id, after, limit).await?;
        for checkpoint in &mut checkpoints {
            checkpoint.checkpoint_data = self.decrypt_json_value(&checkpoint.checkpoint_data)?;
        }
        Ok(checkpoints)
    }

    async fn prune_checkpoints(&self, instance_id: InstanceId, keep: u32) -> Result<u64, StorageError>;
    }
}

passthrough_impl! {
    impl crate::MobileSyncStore for EncryptingStorage {
    // Device/status/approval methods are pass-through (no secret-bearing
    // columns). Only command payloads can carry resolved credentials, so those
    // are encrypted at rest and decrypted on the way out to the device (which
    // receives plaintext over TLS).

    async fn register_mobile_device(&self, device: &crate::MobileDevice) -> Result<(), StorageError>;
    async fn get_mobile_device(&self, device_id: &str) -> Result<Option<crate::MobileDevice>, StorageError>;
    async fn update_device_last_sync(&self, device_id: &str) -> Result<(), StorageError>;
    async fn list_mobile_devices(&self, tenant_id: Option<&str>, limit: u32) -> Result<Vec<crate::MobileDevice>, StorageError>;
    async fn mark_stale_devices_inactive(&self, stale_after_secs: i64) -> Result<u64, StorageError>;
    async fn upsert_mobile_instance_status(&self, status: &crate::MobileInstanceStatus) -> Result<(), StorageError>;
    async fn upsert_mobile_instance_status_batch(&self, statuses: &[crate::MobileInstanceStatus]) -> Result<(), StorageError>;
    async fn list_mobile_instance_status(&self, tenant_id: Option<&str>, device_id: Option<&str>, limit: u32) -> Result<Vec<crate::MobileInstanceStatus>, StorageError>;
    async fn insert_mobile_approval(&self, approval: &crate::MobileApprovalRequest) -> Result<bool, StorageError>;
    async fn get_mobile_approval(&self, id: &str) -> Result<Option<crate::MobileApprovalRequest>, StorageError>;
    async fn resolve_mobile_approval(&self, id: &str, resolution: &str) -> Result<Option<crate::MobileApprovalRequest>, StorageError>;
    async fn list_mobile_approvals(&self, tenant_id: Option<&str>, state: Option<&str>, limit: u32) -> Result<Vec<crate::MobileApprovalRequest>, StorageError>;
    async fn list_mobile_approvals_page(&self, tenant_id: Option<&str>, state: Option<&str>, limit: u32, offset: u64) -> Result<Vec<crate::MobileApprovalRequest>, StorageError>;
    async fn insert_mobile_approvals_batch(&self, approvals: &[crate::MobileApprovalRequest]) -> Result<u64, StorageError>;
    async fn expire_mobile_approvals(&self) -> Result<u64, StorageError>;

    async fn create_mobile_command_if_absent(
        &self,
        command: &crate::MobileCommand,
    ) -> Result<bool, StorageError> {
        let mut encrypted = command.clone();
        encrypted.payload = self.encrypt_string_field(&command.payload)?;
        self.inner.create_mobile_command_if_absent(&encrypted).await
    }

    async fn create_mobile_command(
        &self,
        command: &crate::MobileCommand,
    ) -> Result<(), StorageError> {
        // Encrypt the payload at rest — it can contain resolved credentials
        // (a step delegation's params). The plaintext only ever lives in the
        // HTTPS sync response after fetch_pending_commands decrypts it.
        let mut encrypted = command.clone();
        encrypted.payload = self.encrypt_string_field(&command.payload)?;
        self.inner.create_mobile_command(&encrypted).await
    }

    async fn create_mobile_command_with_wake(
        &self,
        command: &crate::MobileCommand,
        tenant_id: &str,
        created_at: chrono::DateTime<chrono::Utc>,
    ) -> Result<uuid::Uuid, StorageError> {
        let mut encrypted = command.clone();
        encrypted.payload = self.encrypt_string_field(&command.payload)?;
        self.inner
            .create_mobile_command_with_wake(&encrypted, tenant_id, created_at)
            .await
    }

    async fn fetch_pending_commands(
        &self,
        device_id: &str,
        limit: u32,
    ) -> Result<Vec<crate::MobileCommand>, StorageError> {
        let mut commands = self.inner.fetch_pending_commands(device_id, limit).await?;
        for cmd in &mut commands {
            // One undecryptable row (rotated-away key, truncated ciphertext)
            // must not fail the listing and wedge every sync of the device
            // until the row ages out: substitute a marker the caller skips.
            match self.decrypt_string_field(&cmd.payload) {
                Ok(plain) => cmd.payload = plain,
                Err(error) => {
                    tracing::error!(
                        command_id = %cmd.id,
                        device_id = %cmd.device_id,
                        %error,
                        "mobile command payload failed to decrypt; skipping it"
                    );
                    crate::UNREADABLE_COMMAND_PAYLOAD.clone_into(&mut cmd.payload);
                }
            }
        }
        Ok(commands)
    }

    async fn ack_mobile_commands(&self, device_id: &str, command_ids: &[String]) -> Result<u64, StorageError>;
    async fn cleanup_acked_commands(&self, older_than_secs: i64) -> Result<u64, StorageError>;
    async fn cleanup_expired_commands(&self, ttl_secs: i64) -> Result<u64, StorageError>;
    }
}

#[async_trait::async_trait]
impl orch8_push::PushOutboxStore for EncryptingStorage {
    async fn enqueue_wake(
        &self,
        tenant_id: &str,
        device_id: &str,
        command_id: &str,
        created_at: chrono::DateTime<chrono::Utc>,
    ) -> Result<uuid::Uuid, String> {
        self.inner
            .enqueue_wake(tenant_id, device_id, command_id, created_at)
            .await
    }

    async fn claim_due_wakes(
        &self,
        now: chrono::DateTime<chrono::Utc>,
        lease_until: chrono::DateTime<chrono::Utc>,
        limit: u32,
    ) -> Result<Vec<orch8_push::ClaimedWake>, String> {
        self.inner.claim_due_wakes(now, lease_until, limit).await
    }

    async fn record_wake_outcome(
        &self,
        wake: &orch8_push::ClaimedWake,
        outcome: &orch8_push::WakeAttemptOutcome,
        recorded_at: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), String> {
        self.inner
            .record_wake_outcome(wake, outcome, recorded_at)
            .await
    }

    async fn record_command_acks(
        &self,
        tenant_id: &str,
        device_id: &str,
        command_ids: &[String],
        acked_at: chrono::DateTime<chrono::Utc>,
    ) -> Result<u64, String> {
        self.inner
            .record_command_acks(tenant_id, device_id, command_ids, acked_at)
            .await
    }

    async fn enqueue_collapsible_wake(
        &self,
        wake: &orch8_push::CollapsibleWake,
    ) -> Result<uuid::Uuid, String> {
        self.inner.enqueue_collapsible_wake(wake).await
    }

    async fn prune_wakes(
        &self,
        created_before: chrono::DateTime<chrono::Utc>,
    ) -> Result<u64, String> {
        self.inner.prune_wakes(created_before).await
    }
}

impl EncryptingStorage {
    async fn merge_context_with_claim(
        &self,
        id: InstanceId,
        key: &str,
        value: &serde_json::Value,
        claim_token: Option<DateTime<Utc>>,
    ) -> Result<bool, StorageError> {
        const MAX_ATTEMPTS: u32 = 20;
        const BASE_BACKOFF_MS: u64 = 5;
        const MAX_BACKOFF_MS: u64 = 200;

        // Pre-allocate the key string outside the CAS loop to avoid
        // redundant heap allocations on each retry.
        let key_owned = key.to_string();
        let mut value = value.clone();
        crate::externalizing::escape_literals(&mut value);

        // Encrypted context is a single blob -- read -> decrypt -> merge ->
        // encrypt -> CAS write. Retry on contention (another writer
        // updated `updated_at` between our read and write). Each retry
        // re-decrypts/re-encrypts the whole blob, so under sustained
        // concurrent writers to the same instance this is markedly more
        // contention-prone than the plaintext path's single atomic
        // `jsonb_set`; jittered backoff plus a generous retry bound keeps a
        // burst of concurrent branch/signal writers from hard-failing the
        // step instead of just taking a little longer.
        //
        // MAX_ATTEMPTS=20 is an intentional fan-in ceiling, not a bug to be
        // "fixed" into an unbounded loop: it bounds worst-case latency for a
        // single `merge_context_data` call under contention. If a workload
        // regularly needs more than ~20 concurrent writers merging into the
        // same instance's context, that's a signal to raise the bound (and
        // re-check `MAX_BACKOFF_MS`) rather than remove it.
        for attempt in 0..MAX_ATTEMPTS {
            let Some(mut instance) = self.inner.get_instance(id).await? else {
                return Ok(claim_token.is_none());
            };
            let snapshot_ts = instance.updated_at;
            self.decrypt_instance(&mut instance)?;

            if !instance.context.data.is_object() {
                instance.context.data = serde_json::Value::Object(serde_json::Map::new());
            }
            if let Some(map) = instance.context.data.as_object_mut() {
                map.insert(key_owned.clone(), value.clone());
            }

            self.encrypt_context_mut(id, &mut instance.context)?;
            let landed = if let Some(token) = claim_token {
                match self
                    .inner
                    .update_instance_context_cas_claimed(id, &instance.context, snapshot_ts, token)
                    .await?
                {
                    Some(landed) => landed,
                    None => return Ok(false),
                }
            } else {
                self.inner
                    .update_instance_context_cas(id, &instance.context, snapshot_ts)
                    .await?
            };
            if landed {
                return Ok(true);
            }

            let backoff_ms =
                (BASE_BACKOFF_MS.saturating_mul(1u64 << attempt.min(6))).min(MAX_BACKOFF_MS);
            let jittered_ms = rand::random_range(backoff_ms / 2..=backoff_ms.max(1));
            tokio::time::sleep(std::time::Duration::from_millis(jittered_ms)).await;
        }
        Err(StorageError::Query(format!(
            "merge_context_data: CAS contention exceeded retries ({MAX_ATTEMPTS}) for instance {id}"
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::WorkerStore;
    use orch8_types::queue_dispatch::{DispatchMode, QueueDispatchConfig};
    use serde_json::json;

    fn test_encryptor() -> FieldEncryptor {
        FieldEncryptor::from_hex_key(
            "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        )
        .unwrap()
    }

    #[tokio::test]
    async fn queue_dispatch_secret_is_encrypted_at_rest_and_preserved_on_update() {
        let inner: Arc<dyn crate::StorageBackend> =
            Arc::new(crate::sqlite::SqliteStorage::in_memory().await.unwrap());
        let enc = EncryptingStorage::new(Arc::clone(&inner), test_encryptor());
        let now = Utc::now();
        let config = QueueDispatchConfig {
            tenant_id: "tenant-a".into(),
            queue_name: "jobs".into(),
            mode: DispatchMode::Push,
            push_url: Some("https://example.invalid/push".into()),
            secret: Some("signing-key".into()),
            created_at: now,
            updated_at: now,
        };
        enc.upsert_queue_dispatch(&config).await.unwrap();
        let raw = inner
            .get_queue_dispatch("tenant-a", "jobs")
            .await
            .unwrap()
            .unwrap();
        let ciphertext = raw.secret.unwrap();
        assert_ne!(ciphertext, "signing-key");
        assert!(FieldEncryptor::is_encrypted(&json!(ciphertext.as_str())));
        assert_eq!(
            enc.get_queue_dispatch("tenant-a", "jobs")
                .await
                .unwrap()
                .unwrap()
                .secret
                .as_deref(),
            Some("signing-key")
        );

        let mut update = config.clone();
        update.secret = None;
        let returned = enc.set_queue_dispatch(&update, true).await.unwrap();
        assert_eq!(returned.secret.as_deref(), Some("signing-key"));
        assert_eq!(
            inner
                .get_queue_dispatch("tenant-a", "jobs")
                .await
                .unwrap()
                .unwrap()
                .secret
                .as_deref(),
            Some(ciphertext.as_str())
        );
        assert!(
            enc.set_queue_dispatch(&update, false)
                .await
                .unwrap()
                .secret
                .is_none()
        );

        update.secret = Some("replacement".into());
        assert_eq!(
            enc.set_queue_dispatch(&update, false)
                .await
                .unwrap()
                .secret
                .as_deref(),
            Some("replacement")
        );
        let raw = inner
            .get_queue_dispatch("tenant-a", "jobs")
            .await
            .unwrap()
            .unwrap();
        assert!(FieldEncryptor::is_encrypted(&json!(raw.secret.unwrap())));
    }

    #[test]
    fn is_encrypted_returns_true_for_encrypted_prefix() {
        let enc = test_encryptor();
        let encrypted = enc.encrypt_value(&json!({"secret": "data"})).unwrap();
        assert!(FieldEncryptor::is_encrypted(&encrypted));
    }

    #[test]
    fn is_encrypted_returns_false_for_plain_text() {
        assert!(!FieldEncryptor::is_encrypted(&json!("hello world")));
    }

    #[test]
    fn is_encrypted_returns_false_for_empty_string() {
        assert!(!FieldEncryptor::is_encrypted(&json!("")));
    }

    #[test]
    fn is_encrypted_returns_false_for_non_string_values() {
        assert!(!FieldEncryptor::is_encrypted(&json!(42)));
        assert!(!FieldEncryptor::is_encrypted(&json!(null)));
        assert!(!FieldEncryptor::is_encrypted(&json!(true)));
        assert!(!FieldEncryptor::is_encrypted(&json!([1, 2, 3])));
        assert!(!FieldEncryptor::is_encrypted(&json!({"key": "value"})));
    }

    #[test]
    fn decrypt_value_leaves_plain_string_unchanged() {
        let enc = test_encryptor();
        let plain = json!("not encrypted");
        let result = enc.decrypt_value(&plain).unwrap();
        assert_eq!(result, plain);
    }

    #[test]
    fn decrypt_value_leaves_empty_string_unchanged() {
        let enc = test_encryptor();
        let empty = json!("");
        let result = enc.decrypt_value(&empty).unwrap();
        assert_eq!(result, empty);
    }

    #[test]
    fn decrypt_value_leaves_non_string_unchanged() {
        let enc = test_encryptor();
        let obj = json!({"a": 1});
        assert_eq!(enc.decrypt_value(&obj).unwrap(), obj);

        let arr = json!([1, 2, 3]);
        assert_eq!(enc.decrypt_value(&arr).unwrap(), arr);

        let num = json!(42);
        assert_eq!(enc.decrypt_value(&num).unwrap(), num);

        let nul = json!(null);
        assert_eq!(enc.decrypt_value(&nul).unwrap(), nul);
    }

    #[test]
    fn encrypt_decrypt_roundtrip_object() {
        let enc = test_encryptor();
        let original = json!({"user": "alice", "count": 7, "nested": {"ok": true}});
        let encrypted = enc.encrypt_value(&original).unwrap();
        let decrypted = enc.decrypt_value(&encrypted).unwrap();
        assert_eq!(decrypted, original);
    }

    #[test]
    fn encrypt_decrypt_roundtrip_string() {
        let enc = test_encryptor();
        let original = json!("sensitive payload");
        let encrypted = enc.encrypt_value(&original).unwrap();
        let decrypted = enc.decrypt_value(&encrypted).unwrap();
        assert_eq!(decrypted, original);
    }

    #[test]
    fn encrypt_decrypt_roundtrip_number() {
        let enc = test_encryptor();
        let original = json!(-123.456);
        let encrypted = enc.encrypt_value(&original).unwrap();
        let decrypted = enc.decrypt_value(&encrypted).unwrap();
        assert_eq!(decrypted, original);
    }

    #[test]
    fn encrypt_decrypt_roundtrip_null() {
        let enc = test_encryptor();
        let original = json!(null);
        let encrypted = enc.encrypt_value(&original).unwrap();
        let decrypted = enc.decrypt_value(&encrypted).unwrap();
        assert_eq!(decrypted, original);
    }

    #[test]
    fn encrypt_decrypt_roundtrip_array() {
        let enc = test_encryptor();
        let original = json!([1, "two", null, {"three": 3}]);
        let encrypted = enc.encrypt_value(&original).unwrap();
        let decrypted = enc.decrypt_value(&encrypted).unwrap();
        assert_eq!(decrypted, original);
    }

    #[test]
    fn encrypted_value_has_prefix() {
        let enc = test_encryptor();
        let encrypted = enc.encrypt_value(&json!("x")).unwrap();
        let s = encrypted.as_str().unwrap();
        assert!(s.starts_with("enc:v1:"));
    }

    #[test]
    fn encrypt_produces_different_ciphertext_each_time() {
        let enc = test_encryptor();
        let v = json!({"secret": "data"});
        let a = enc.encrypt_value(&v).unwrap();
        let b = enc.encrypt_value(&v).unwrap();
        assert_ne!(a, b, "nonce randomness should produce distinct ciphertexts");
    }

    #[tokio::test]
    async fn llm_cache_entries_are_encrypted_at_rest_and_row_bound() {
        use crate::AiStore;
        use std::sync::Arc;

        let inner: Arc<dyn crate::StorageBackend> =
            Arc::new(crate::sqlite::SqliteStorage::in_memory().await.unwrap());
        let enc = EncryptingStorage::new(Arc::clone(&inner), test_encryptor());
        // Storage keeps microseconds; Linux clocks report nanoseconds.
        let now = chrono::SubsecRound::trunc_subsecs(chrono::Utc::now(), 6);
        let entry = orch8_types::ai::LlmCacheEntry {
            tenant_id: "t1".into(),
            cache_key: "k1".into(),
            partition_key: "p".into(),
            provider: "openai".into(),
            model: "gpt-4o".into(),
            response: json!({"message": {"content": "top secret answer"}}),
            embedding: Some(json!([0.5, 0.25])),
            input_tokens: 3,
            output_tokens: 4,
            size_bytes: 10,
            created_at: now,
            expires_at: now + chrono::Duration::minutes(5),
        };
        enc.put_llm_cache_entry(&entry).await.unwrap();

        let raw = inner
            .get_llm_cache_entry("t1", "k1", now)
            .await
            .unwrap()
            .unwrap();
        assert!(
            FieldEncryptor::is_encrypted(&raw.response),
            "response sealed at rest"
        );
        assert!(FieldEncryptor::is_encrypted(
            raw.embedding.as_ref().unwrap()
        ));
        assert!(!raw.response.to_string().contains("top secret"));

        let got = enc
            .get_llm_cache_entry("t1", "k1", now)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(got, entry);
        let listed = enc
            .list_llm_cache_partition("t1", "p", now, 5)
            .await
            .unwrap();
        assert_eq!(listed, vec![entry.clone()]);

        // A ciphertext copied onto another tenant's row fails to open (AAD).
        let mut moved = raw.clone();
        moved.tenant_id = "t2".into();
        inner.put_llm_cache_entry(&moved).await.unwrap();
        assert!(enc.get_llm_cache_entry("t2", "k1", now).await.is_err());
    }

    #[tokio::test]
    async fn artifact_bytes_are_encrypted_at_rest() {
        use crate::ResourceStore;
        use crate::artifacts::ObjectArtifactStore;
        use std::sync::Arc;

        let plain = b"\x89PNG sensitive user document".to_vec();
        let inner: Arc<dyn crate::StorageBackend> = Arc::new(
            crate::sqlite::SqliteStorage::in_memory()
                .await
                .unwrap()
                .with_artifact_store(Arc::new(ObjectArtifactStore::memory())),
        );
        let enc = EncryptingStorage::new(Arc::clone(&inner), test_encryptor());

        let aref = enc
            .put_artifact(
                InstanceId::new(),
                "image/png",
                bytes::Bytes::from(plain.clone()),
            )
            .await
            .unwrap();

        // The wrapper decrypts on read → caller sees plaintext.
        assert_eq!(enc.get_artifact(&aref.key).await.unwrap().unwrap(), plain);
        // The ref reports the PLAINTEXT size, not the ciphertext size (B2).
        assert_eq!(aref.size, plain.len() as u64);
        // The underlying store holds magic-framed ciphertext, NOT plaintext.
        let at_rest = inner.get_artifact(&aref.key).await.unwrap().unwrap();
        assert_ne!(at_rest, plain, "artifact must not be stored in plaintext");
        assert!(
            at_rest.starts_with(ARTIFACT_ENC_MAGIC),
            "encrypted blobs are framed with the magic header"
        );
    }

    #[tokio::test]
    async fn pre_encryption_plaintext_artifact_reads_back_unchanged() {
        // B1: a blob written before encryption was enabled (no magic header)
        // must read back as-is through the encrypting wrapper, not error.
        use crate::ResourceStore;
        use crate::artifacts::ObjectArtifactStore;
        use std::sync::Arc;

        let plain = b"legacy plaintext blob".to_vec();
        let inner: Arc<dyn crate::StorageBackend> = Arc::new(
            crate::sqlite::SqliteStorage::in_memory()
                .await
                .unwrap()
                .with_artifact_store(Arc::new(ObjectArtifactStore::memory())),
        );
        // Write WITHOUT the encrypting wrapper (simulates a pre-encryption blob).
        let aref = inner
            .put_artifact(
                InstanceId::new(),
                "text/plain",
                bytes::Bytes::from(plain.clone()),
            )
            .await
            .unwrap();

        let enc = EncryptingStorage::new(Arc::clone(&inner), test_encryptor());
        // Reading through the wrapper returns the plaintext as-is (no decrypt error).
        assert_eq!(enc.get_artifact(&aref.key).await.unwrap().unwrap(), plain);
    }

    #[tokio::test]
    async fn artifacts_enabled_reflects_backend_and_delegates() {
        // B3: artifacts_enabled() must be false without a backend, true with one,
        // and the encrypting wrapper delegates to inner.
        use crate::ResourceStore;
        use crate::artifacts::ObjectArtifactStore;
        use std::sync::Arc;

        let no_backend = crate::sqlite::SqliteStorage::in_memory().await.unwrap();
        assert!(!no_backend.artifacts_enabled());

        let with_backend: Arc<dyn crate::StorageBackend> = Arc::new(
            crate::sqlite::SqliteStorage::in_memory()
                .await
                .unwrap()
                .with_artifact_store(Arc::new(ObjectArtifactStore::memory())),
        );
        assert!(with_backend.artifacts_enabled());
        let enc = EncryptingStorage::new(with_backend, test_encryptor());
        assert!(enc.artifacts_enabled(), "wrapper must delegate to inner");
    }
}
